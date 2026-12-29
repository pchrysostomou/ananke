#!/usr/bin/env bash
# One job of the nightly (D-064). `scripts/nightly.sh <number>` runs one shard: the tests of
# ananke-sim's integration binaries (sim/tests/*.rs) that scripts/nightly-shards.txt assigns
# to it, binary by binary. `scripts/nightly.sh rest` runs every other test in the workspace,
# skipping the table's by exact name, so all jobs together run each test once. The
# seed counts come from the environment as at every tier: the workflow sets ANANKE_SEEDS to
# 10 000 and ANANKE_DEEP_SEEDS to 1 000 for its nightly tier, and 1 000 and none for its
# premerge tier (D-154), and the same command runs a shard at any count here.
# Anything after the shard goes to the test harness: `scripts/nightly.sh 3 --list` names the
# tests shard 3 runs without running them. CI (D-152) selects the same whole tests with
# `--ci` before the shard, using the CI shard in column five and ordinary test output capture.
# The unoptimized night (D-206) takes `--dev` in its place: CI's shards again, each binary to
# its end.
#
# Every shard builds in the sweep profile (D-197, D-205) except CI's `rest`, which builds in
# the dev profile: once on each head every test target is built, and the tests outside the
# table are run, unoptimized. With `--dev` every shard builds so.
#
# PROPOSED(D-156): the nightly and CI group columns select the same whole tests.
# Each numbered shard runs every selected binary and reports failures at the end. In
# nightly mode, `rest` uses `--no-fail-fast` so its log holds every verdict and rate.
# Before a shard runs a binary it checks that the binary has every test its rows name.
# A filter that matches nothing passes, so a row pointing at the wrong binary would
# otherwise run its test nowhere on a green night.
set -euo pipefail
cd "$(dirname "$0")/.."
test_command=(cargo test --profile sweep)
workspace=(--workspace --all-features --all-targets)
harness=(--exact)
if [[ ${1:-} == --ci ]]; then
    tier=ci
    group_column=5
    shift
    if [[ ${1:-} == rest ]]; then
        test_command=(cargo test)
    fi
elif [[ ${1:-} == --dev ]]; then
    tier=dev
    group_column=5
    test_command=(cargo test)
    workspace+=(--no-fail-fast)
    shift
else
    tier=nightly
    group_column=1
    workspace+=(--no-fail-fast)
    harness+=(--nocapture)
fi
shard="${1:?usage: scripts/nightly.sh [--ci | --dev] <shard | rest> [test harness arguments]}"
shift
extra=("$@")
table=scripts/nightly-shards.txt
export RUSTFLAGS="${RUSTFLAGS:--D warnings}"
# With PREMERGE_ENV_RECORD set, as the nightly workflow's premerge step sets it,
# scripts/premerge-env.sh records the environment cargo runs in to the file it names, here,
# after the export above and before cargo, and a record that cannot be taken or written
# fails the job (D-154). Unset, nothing is recorded.
if [ -n "${PREMERGE_ENV_RECORD+set}" ]; then
    scripts/premerge-env.sh > "$PREMERGE_ENV_RECORD"
fi

if [ "$shard" = rest ]; then
    set -- "${harness[@]}" ${extra[@]+"${extra[@]}"}
    tests=$(awk -F'\t' '!/^#/ { print $4 }' "$table")
    if [ -z "$tests" ]; then
        echo "$tier: no simulation tests in $table" >&2
        exit 2
    fi
    while IFS= read -r test; do
        set -- "$@" --skip "$test"
    done <<< "$tests"
    "${test_command[@]}" "${workspace[@]}" -- "$@"
    echo "$tier: the rest green at ${ANANKE_SEEDS:-20} seeds"
    exit 0
fi

binaries=$(awk -F'\t' -v col="$group_column" -v s="$shard" '!/^#/ && $col == s { print $2 }' "$table" | sort -u)
if [ -z "$binaries" ]; then
    echo "$tier: $table has no shard $shard" >&2
    exit 2
fi
failed=""
for binary in $binaries; do
    tests=$(awk -F'\t' -v col="$group_column" -v s="$shard" -v b="$binary" '!/^#/ && $col == s && $2 == b { print $4 }' "$table")
    named=$(printf '%s\n' "$tests" | grep -c .)
    set -- --list --exact
    while IFS= read -r test; do
        set -- "$@" "$test"
    done <<< "$tests"
    found=$("${test_command[@]}" -q -p ananke-sim --all-features --test "$binary" -- "$@" | grep -c ': test$' || true)
    if [ "$found" -ne "$named" ]; then
        echo "$tier: shard $shard names $named tests of $binary, but $binary has $found of them" >&2
        failed="$failed $binary"
        continue
    fi
    set -- "${harness[@]}" ${extra[@]+"${extra[@]}"}
    while IFS= read -r test; do
        set -- "$@" "$test"
    done <<< "$tests"
    "${test_command[@]}" -p ananke-sim --all-features --test "$binary" -- "$@" || failed="$failed $binary"
done
if [ -n "$failed" ]; then
    echo "$tier: shard $shard failed in:$failed" >&2
    exit 1
fi
echo "$tier: shard $shard green at ${ANANKE_SEEDS:-20} seeds"
