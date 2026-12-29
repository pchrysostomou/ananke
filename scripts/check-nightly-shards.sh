#!/usr/bin/env bash
# Holds the nightly's shard table (scripts/nightly-shards.txt, D-064) to the tests that
# exist, so a sweep can neither fall out of the nightly nor run in it twice. It fails when
# a row has an invalid nightly or CI shard, names a binary outside sim/tests, or a test it does
# not have; when a row appears twice; when a test of sim/tests/*.rs is in no row; when a shard
# has no row, no job in the workflow or no header with its rows' total; when one of CI's groups
# has no job in the unoptimized night (D-289); and when a name in the
# table also names a test outside the table, which the `rest` job's `--skip`, matching by name
# alone, would then skip. Its arguments go to `cargo test`: the caller names the profile it has
# just built the tests in (`--profile sweep` in the gate, none in CI's workspace job, D-205), so
# listing them builds nothing new; if listing fails, it prints cargo's own errors rather than
# failing silently.
set -euo pipefail
cd "$(dirname "$0")/.."
table=scripts/nightly-shards.txt
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
fail=0
numbers() { awk -v n="$1" 'BEGIN { for (i = 1; i <= n; i++) print i }'; }

# The table says once how many shards the nightly has (D-206). Its rows, its headers and the
# workflow's matrix are each held to that number below, so a shard that all three of them lost
# still fails the check.
shards=$(sed -n 's/^# shards: //p' "$table")
if [[ ! "$shards" =~ ^[1-9][0-9]*$ ]]; then
    echo "check-nightly-shards: $table must say once how many shards the nightly has: '# shards: <number>'" >&2
    exit 1
fi

grep -v '^#' "$table" | awk -F'\t' '{ print $2 "\t" $4 }' | sort > "$work/table"
# PROPOSED(D-156): every row assigns its test to both tiers.
awk -F'\t' -v n="$shards" '!/^#/ && (NF != 5 || $1 !~ /^[1-9][0-9]*$/ || $1 + 0 > n + 0 ||
    $5 !~ /^[1-6]$/ || $3 !~ /^[0-9]+[.][0-9]$/) { print }' "$table" > "$work/malformed"
if [ -s "$work/malformed" ]; then
    echo "check-nightly-shards: rows that are not <nightly 1-$shards> <binary> <cpu_s> <test> <CI 1-6>:" >&2
    cat "$work/malformed" >&2
    fail=1
fi
# A missing group can silently shrink a workflow matrix when its tests are moved.
for column in 1 5; do
    if [ "$column" -eq 1 ]; then
        groups=$shards
    else
        groups=6
    fi
    numbers "$groups" > "$work/groups"
    if ! diff -u "$work/groups" <(awk -F'\t' -v c="$column" '!/^#/ {print $c}' "$table" | sort -nu); then
        echo "check-nightly-shards: column $column must contain every group from 1 to $groups" >&2
        fail=1
    fi
done
# The workflow keeps the nightly matrix on one line. Check its actual jobs too:
# a row can be valid in the table while its job is absent from the workflow.
sed -n 's/^[[:space:]]*shard: \[\(.*\)\]$/\1/p' .github/workflows/nightly.yml |
    tr ',' '\n' | sed -E 's/^[[:space:]]*"([^"]+)"[[:space:]]*$/\1/' |
    sort > "$work/nightly-jobs"
{ numbers "$shards"; echo rest; } | sort > "$work/expected-jobs"
if ! diff -u "$work/expected-jobs" "$work/nightly-jobs"; then
    echo "check-nightly-shards: the nightly matrix must run each numbered group and rest once" >&2
    fail=1
fi
# The unoptimized night divides the tests as CI does, so its jobs are the table's CI groups and rest.
# D-289
sed -n "s/^[[:space:]]*shard: \[\(.*\)\]\$/\1/p" .github/workflows/nightly-dev.yml |
    tr ',' '\n' | sed -E "s/^[[:space:]]*'([^']+)'[[:space:]]*\$/\1/" |
    sort > "$work/dev-jobs"
{ awk -F'\t' '!/^#/ { print $5 }' "$table" | sort -u; echo rest; } | sort > "$work/expected-dev-jobs"
if ! diff -u "$work/expected-dev-jobs" "$work/dev-jobs"; then
    echo "check-nightly-shards: the unoptimized night must run each of CI's groups and rest once" >&2
    fail=1
fi

uniq -d "$work/table" > "$work/twice"
if [ -s "$work/twice" ]; then
    echo "check-nightly-shards: rows listed twice:" >&2
    cat "$work/twice" >&2
    fail=1
fi

: > "$work/exists"
for file in sim/tests/*.rs; do
    binary=$(basename "$file" .rs)
    cargo test -q "$@" -p ananke-sim --all-features --test "$binary" -- --list 2> "$work/err" |
        sed -n 's/: test$//p' | awk -v binary="$binary" '{ print binary "\t" $0 }' >> "$work/exists" ||
        { echo "check-nightly-shards: could not list the tests of sim/tests/$binary.rs:" >&2; cat "$work/err" >&2; exit 1; }
done
sort -o "$work/exists" "$work/exists"
comm -23 "$work/table" "$work/exists" > "$work/stale"
comm -13 "$work/table" "$work/exists" > "$work/missing"
if [ -s "$work/stale" ]; then
    echo "check-nightly-shards: the table names tests that do not exist (renamed or removed?):" >&2
    cat "$work/stale" >&2
    fail=1
fi
if [ -s "$work/missing" ]; then
    echo "check-nightly-shards: tests in no shard of $table (name one for each):" >&2
    cat "$work/missing" >&2
    fail=1
fi

cargo test -q "$@" --workspace --all-features --all-targets -- --list 2> "$work/err" |
    sed -n 's/: test$//p' | sort > "$work/everywhere" ||
    { echo "check-nightly-shards: could not list the workspace's tests:" >&2; cat "$work/err" >&2; exit 1; }
cut -f2 "$work/table" | sort > "$work/names"
comm -12 <(sort -u "$work/names") <(sort -u "$work/everywhere") |
    while IFS= read -r name; do
        in_table=$(grep -cxF "$name" "$work/names")
        in_workspace=$(grep -cxF "$name" "$work/everywhere")
        if [ "$in_workspace" -ne "$in_table" ]; then
            echo "$name"
        fi
    done > "$work/shadowed"
if [ -s "$work/shadowed" ]; then
    echo "check-nightly-shards: names in the table that also name a test outside it, which the rest job would skip:" >&2
    cat "$work/shadowed" >&2
    fail=1
fi

# The `# shard N: X cpu s` headers are the table's own summary and nothing recomputed
# them: PROPOSED D-086 added four rows, moved four shards' totals and left all six headers
# reading the figures from before, which the prose two lines above them then contradicted.
# The gate could not see it, so it checks it now. A tenth of a CPU second of slack absorbs
# the rounding of the rows themselves.
# PROPOSED(D-086): the shard headers are checked against the rows they summarise.
if ! diff -u <(numbers "$shards") <(sed -n 's/^# shard \([0-9]*\):.*/\1/p' "$table" | sort -n); then
    echo "check-nightly-shards: $table must have one header for each shard from 1 to $shards, and no other" >&2
    fail=1
fi
for shard in $(numbers "$shards"); do
    declared=$(sed -n "s/^# shard $shard: \([0-9.]*\) cpu s\$/\1/p" "$table")
    if [[ ! "$declared" =~ ^[0-9]+[.][0-9]$ ]]; then
        echo "check-nightly-shards: expected one '# shard $shard: <cpu_s> cpu s' header in $table" >&2
        fail=1
        continue
    fi
    computed=$(grep -v '^#' "$table" | awk -F'\t' -v s="$shard" '$1 == s { t += $3 } END { printf "%.1f", t }')
    if ! awk -v a="$declared" -v b="$computed" 'BEGIN { exit ((a - b) < 0.11 && (b - a) < 0.11) ? 0 : 1 }'; then
        echo "check-nightly-shards: shard $shard's header says $declared cpu s, its rows total $computed" >&2
        fail=1
    fi
done

if [ "$fail" -ne 0 ]; then
    exit 1
fi
echo "check-nightly-shards: $(wc -l < "$work/table" | tr -d ' ') tests in $shards nightly shards and six CI shards, none missing, none twice"
