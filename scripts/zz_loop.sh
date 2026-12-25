#!/usr/bin/env bash
# loop.sh PART OF: puts each PART-th plant of zz_plants into the tree, runs the tests of the checks, takes it out.
set -uo pipefail
export CARGO_TARGET_DIR=$PWD/target/zz
out=$(mktemp)
go() { cargo test -p ananke-shard --lib invariants:: --no-fail-fast > "$out" 2>&1; }
failed() { sed -nE 's/^test (.*) \.\.\. FAILED$/\1/p' "$out" | sort; }
go || { echo "LOOP base fails:"; failed; tail -60 "$out"; exit 1; }
echo "LOOP base: $(grep -E '^test result' "$out")"
n=0 odd=0
while IFS=$'\t' read -r name fails whose; do
    n=$((n + 1))
    [ $((n % $2)) -eq "$1" ] || continue
    git apply "zz_plants/$name.patch" || { echo "LOOP $name: DOES NOT APPLY"; odd=1; continue; }
    if go; then echo "LOOP $whose $name: SURVIVES"; odd=1
    elif ! grep -q '^test result: FAILED' "$out"; then echo "LOOP $whose $name: DOES NOT BUILD $(grep -m1 -E '^error' "$out")"; odd=1
    elif [ "$fails" != - ] && ! failed | grep -qxF "$fails"; then echo "LOOP $whose $name: CAUGHT BY OTHERS than $fails: $(failed | tr '\n' ' ')"; odd=1
    else echo "LOOP $whose $name: caught, $(failed | wc -l) tests: $(failed | sed 's/invariants::tests:://' | tr '\n' ' ')"; fi
    git apply -R "zz_plants/$name.patch" || { echo "LOOP cannot take $name out"; exit 1; }
done < zz_plants/list.tsv
git diff --quiet || { echo "LOOP the tree is not as it was"; exit 1; }
go || { echo "LOOP base fails at the end"; exit 1; }
echo "LOOP end of part $1, $n plants in the list, odd $odd"
