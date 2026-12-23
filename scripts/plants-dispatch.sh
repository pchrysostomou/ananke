#!/usr/bin/env bash
# Starts .github/workflows/plants.yml (D-203) with the cases of a manifest.
#
# usage: scripts/plants-dispatch.sh MANIFEST REF [--print]
#
# MANIFEST is a JSON file:
#   {
#     "title": "D-199: the checker's witness",
#     "base": "work.patch",
#     "cases": [
#       {"name": "control", "expect": "pass", "test": "-p ananke-sim --lib lin::"},
#       {"name": "witness reported as a violation", "expect": "fail", "patch": "p1.patch",
#        "fails": ["lin::tests::a_bad_witness_panics_and_is_never_a_violation"],
#        "test": "-p ananke-sim --lib lin::"}
#     ]
#   }
# scripts/plant.sh gives the fields of a case, but that here "base" and "patch" name files,
# relative to the manifest, that `git diff --binary` wrote. "base" carries work that is not
# on GitHub yet, and applies to REF, a branch or a tag there whose tree has the workflow.
# With --print the inputs are shown as sizes, and nothing starts.
#
# The run and its patches are public, as the repository is. A patch that holds the path of
# the home directory is refused (AGENTS.md, section 3).
set -euo pipefail

if [ $# -lt 2 ] || [ $# -gt 3 ] || [ "${3:---print}" != --print ]; then
    sed -n '2,/^set -/{/^set -/d;s/^# \{0,1\}//;p;}' "$0" >&2
    exit 2
fi
manifest=$1 ref=$2
dir=$(dirname "$manifest")

fail() { echo "plants-dispatch.sh: $1" >&2; exit 1; }

encode() { # a patch's file, relative to the manifest
    [ -s "$dir/$1" ] || fail "$1 is missing or empty"
    ! grep -qF -- "$HOME" "$dir/$1" || fail "$1 holds the path of the home directory"
    gzip -9nc -- "$dir/$1" | base64 | tr -d '\n'
}

jq -e '
  (.title | type == "string" and length > 0)
  and (.cases | type == "array" and length > 0 and length <= 256)
  and ([.cases[].name] | length == (unique | length))
  and all(.cases[];
    (.name | type == "string" and length > 0) and (.test | type == "string" and length > 0)
    and (.expect == "pass" or (.expect == "fail" and ((.says // []) + (.fails // []) | length > 0)))
    and (keys - ["name", "test", "expect", "fails", "says", "patch", "seeds"] == []))
' "$manifest" > /dev/null || fail "$manifest is not a manifest: see the fields in scripts/plant.sh"

title=$(jq -r .title "$manifest")
base=$(jq -r '.base // empty' "$manifest")
[ -z "$base" ] || base=$(encode "$base")
cases='[]'
count=$(jq '.cases | length' "$manifest")
for ((i = 0; i < count; i++)); do
    one=$(jq -c --argjson i "$i" '.cases[$i]' "$manifest")
    patch=$(jq -r '.patch // empty' <<<"$one")
    if [ -n "$patch" ]; then
        encoded=$(encode "$patch")
        one=$(jq -c --arg p "$encoded" '.patch = $p' <<<"$one")
    fi
    cases=$(jq -c --argjson one "$one" '. + [$one]' <<<"$cases")
done

# GitHub takes 65,535 characters of inputs.
size=$((${#title} + ${#base} + ${#cases}))
echo "plants-dispatch.sh: $count cases on $ref, $size characters of inputs (base ${#base})"
[ "$size" -le 65000 ] || fail "too large for one run: split the manifest, or push the base to a branch"
[ "${3:-}" != --print ] || exit 0
cd "$(dirname "$0")/.."
gh workflow run plants.yml --ref "$ref" -f title="$title" -f base="$base" -f cases="$cases"
