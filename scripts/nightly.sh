#!/usr/bin/env bash
# One job of the nightly (D-064). `scripts/nightly.sh <1-6>` runs one shard: the tests of
# ananke-sim's integration binaries (sim/tests/*.rs) that scripts/nightly-shards.txt assigns
# to it, binary by binary. `scripts/nightly.sh rest` runs every other test in the workspace,
# skipping the table's by exact name, so the seven jobs together run each test once. The
# seed counts come from the environment as at every tier: the workflow sets ANANKE_SEEDS to
# 10 000 and ANANKE_DEEP_SEEDS to 1 000, and the same command runs a shard at any count here.
# Anything after the shard goes to the test harness: `scripts/nightly.sh 3 --list` names the
# tests shard 3 runs without running them. CI (D-152) selects the same whole tests with
# `--ci` before the shard, using its debug profile and ordinary test output capture.
#
# A failing test does not stop the job: every binary of a shard runs, and `rest` runs with
# `--no-fail-fast`, so the night's log holds every sweep's verdict and rate, and the job
# fails at the end if any of them did. Before a shard runs a binary it checks that the
# binary has every test its rows name, since a filter that matches nothing passes: a row
# pointing at the wrong binary would otherwise run its test nowhere on a green night.
set -euo pipefail
cd "$(dirname "$0")/.."
test_command=(cargo test)
workspace=(--workspace --all-features --all-targets)
harness=(--exact)
if [[ ${1:-} == --ci ]]; then
    tier=ci
    shift
else
    tier=nightly
    test_command+=(--release)
    workspace+=(--no-fail-fast)
    harness+=(--nocapture)
fi
shard="${1:?usage: scripts/nightly.sh [--ci] <shard 1-6 | rest> [test harness arguments]}"
shift
extra=("$@")
table=scripts/nightly-shards.txt
export RUSTFLAGS="${RUSTFLAGS:--D warnings}"

if [ "$shard" = rest ]; then
    set -- "${harness[@]}" ${extra[@]+"${extra[@]}"}
    while IFS=$'\t' read -r _ _ _ test; do
        set -- "$@" --skip "$test"
    done < <(grep -v '^#' "$table")
    "${test_command[@]}" "${workspace[@]}" -- "$@"
    echo "$tier: the rest green at ${ANANKE_SEEDS:-20} seeds"
    exit 0
fi

binaries=$(awk -F'\t' -v s="$shard" '!/^#/ && $1 == s { print $2 }' "$table" | sort -u)
if [ -z "$binaries" ]; then
    echo "$tier: $table has no shard $shard" >&2
    exit 2
fi
failed=""
for binary in $binaries; do
    tests=$(awk -F'\t' -v s="$shard" -v b="$binary" '!/^#/ && $1 == s && $2 == b { print $4 }' "$table")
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
