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
#       {"name": "control", "expect": "pass",
#        "test": "-p ananke-sim --lib lin:: -- --nocapture"},
#       {"name": "witness reported as a violation", "expect": "fail", "patch": "p1.patch",
#        "fails": ["lin::tests::a_bad_witness_panics_and_is_never_a_violation"],
#        "says": ["was reported as"],
#        "test": "-p ananke-sim --lib lin:: -- --nocapture"}
#     ]
#   }
# scripts/plant.sh gives the fields of a case, but that here "base" and "patch" name files,
# relative to the manifest, that `git diff --binary` wrote. "base" carries work that is not
# on GitHub yet, and applies to REF, a branch or a tag there whose tree has the workflow.
# With --print the inputs are shown as sizes, and nothing starts.
#
# Each case that expects "fail" needs a control in the manifest, or the manifest is refused:
# a case that expects "pass", with the same "test", the same "seeds" and no "patch". A
# plant's job is green for any failure of the tests in "fails", whatever the cause, and a
# text of "says" counts wherever the output has it. So the plant is shown to be the cause
# only if the control is green and does not print those texts. No script compares the two
# outputs: read them both.
#
# libtest hides what a passing test prints, unless "test" gives it --nocapture or
# --show-output after the `--`. Without one of them the control is silent even about a text
# that the test prints on every run, so it says nothing about "says". Lines of cargo's own
# are never hidden.
#
# "fails" does not name a test's binary, and one name can be in several: raft, engine, wal
# and echo each have a same_seed_gives_byte_identical_trace. Let "test" choose one binary
# (--lib, or --test NAME), or give "says" the failed one as cargo prints it, for example
# "`-p ananke-sim --test raft`". cargo stops at the first binary that fails, so a case that
# names tests of two needs --no-fail-fast in "test".
#
# Three kinds of test need care:
# - One that ends its process leaves no list of failures, so "fails" cannot hold. Give "says"
#   what cargo prints of it, for example "signal: 6, SIGABRT".
# - Doctests. cargo does not build them apart from a run, so a "test" with --doc is red. With
#   `-p ananke-env` alone they run after the crate's other tests.
# - the_correct_engine_passes_every_seed_with_deep_levels. No field sets ANANKE_DEEP_SEEDS,
#   and without it the test passes and runs nothing. `--config env.ANANKE_DEEP_SEEDS='20'` in
#   "test" sets it.
#
# The run is public, as the repository is. A manifest or a patch that holds the path of the
# home directory is refused (AGENTS.md, section 3). The patch of a binary file is compressed,
# so a path in that file is not seen.
set -euo pipefail

# A REF that begins with a dash is an option, and the ref was forgotten.
if [ -z "${2:-}" ] || [[ $2 == -* ]] || [ $# -gt 3 ] || [ "${3:---print}" != --print ]; then
    sed -n '2,/^set -/{/^set -/d;s/^# \{0,1\}//;p;}' "$0" >&2
    exit 2
fi
file=$1 ref=$2
dir=$(dirname "$file")

fail() { echo "plants-dispatch.sh: $1" >&2; exit 1; }

encode() { # a patch's file, relative to the manifest
    [ -s "$dir/$1" ] || fail "$1 is missing or empty"
    ! grep -qF -- "$HOME" "$dir/$1" || fail "$1 holds the path of the home directory"
    gzip -9nc -- "$dir/$1" | base64 | tr -d '\n'
}

# Read once, so that what is checked is what is sent: a pipe is empty at a second read.
manifest=$(jq -ces '
  def line: type == "string" and length > 0 and (test("[\\r\\n]") | not);
  def lines: type == "array" and all(.[]; line);
  def absent_or(key; right): (has(key) | not) or (.[key] | right);
  def case:
    (keys - ["name", "test", "expect", "fails", "says", "patch", "seeds"] == [])
    and (.name | line) and (.test | line) and absent_or("patch"; line)
    and absent_or("fails"; lines) and absent_or("says"; lines)
    and (.expect == "pass" or (.expect == "fail" and ((.says // []) + (.fails // []) | length > 0)))
    and absent_or("seeds"; tostring | test("\\A([1-9][0-9]{0,2}|1000)\\z"));
  def manifest:
    (keys - ["title", "base", "cases"] == [])
    and (.title | line) and absent_or("base"; line)
    and (.cases | type == "array" and length > 0 and length <= 256 and all(.[]; case))
    and ([.cases[].name] | length == (unique | length));
  if length == 1 and (.[0] | manifest) then .[0] else false end
' < "$file") || fail "$file is not a manifest: its keys are title, base and cases, and scripts/plant.sh gives the fields of a case"

# What the manifest says is public with the run, as its patches are.
texts=$(jq -r '.. | strings' <<<"$manifest")
case $texts in *"$HOME"*) fail "$file holds the path of the home directory" ;; esac

alone=$(jq -r '
  def run: [.test, (.seeds // "" | tostring)];
  [.cases[] | select(.expect == "pass" and (has("patch") | not)) | run] as $controls
  | .cases[] | select(.expect == "fail") | select(run as $run | all($controls[]; . != $run)) | .name
' <<<"$manifest")
[ -z "$alone" ] || fail "no control, a case that expects pass with the same test and seeds and no patch, for:
$alone"

title=$(jq -r .title <<<"$manifest")
base=$(jq -r '.base // empty' <<<"$manifest")
[ -z "$base" ] || base=$(encode "$base")
cases='[]'
count=$(jq '.cases | length' <<<"$manifest")
for ((i = 0; i < count; i++)); do
    one=$(jq -c --argjson i "$i" '.cases[$i]' <<<"$manifest")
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
