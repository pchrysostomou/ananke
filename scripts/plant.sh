#!/usr/bin/env bash
# One case of .github/workflows/plants.yml (D-203): applies the case's patches, builds its
# tests, runs them and compares the outcome with the one the case expects.
#
# CASE is a JSON object:
#   name    a short name
#   test    the arguments of `cargo test`, split at spaces, for example
#           "--release -p ananke-sim --lib lin:: -- --nocapture"
#   expect  "fail": cargo test must fail; "pass": it must pass
#   fails   tests that must be in libtest's list of failures, a list of full names
#   says    texts the output must hold, a list
#           a case that expects "fail" gives one of the two, or both
#   patch   base64 of the gzip of a patch for `git apply`; absent for none
#   seeds   ANANKE_SEEDS, 1 to 1000; absent for the default
# BASE is a patch in the same form that is applied first, or empty.
#
# Exits 0 only when the outcome is the expected one, 1 when it is another, and 3 when the
# case shows nothing: a field that is wrong, a patch that does not apply, tests that do not
# build, no test run.
#
# Exit 0 of a case that expects "fail" does not show why its tests failed: `fails` takes any
# failure of the tests it names, and `says` finds its texts anywhere in the output. What
# shows the reason is a control: see the usage text of scripts/plants-dispatch.sh.
set -euo pipefail
cd "$(dirname "$0")/.."

field() { jq -r --arg f "$1" '.[$f] // empty' <<<"$CASE"; }

report() { # exit status, text
    echo "plant.sh: $name: $2"
    if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
        printf '%s\n' "**$name** (its tests are to $expect): $2" >> "$GITHUB_STEP_SUMMARY"
    fi
    exit "$1"
}

apply() { # which patch, its encoded text
    [ -n "$2" ] || return 0
    printf '%s' "$2" | base64 -d | gunzip > "$work/$1.patch" || report 3 "the $1 patch does not decode"
    echo "== the $1 patch"
    cat "$work/$1.patch"
    git apply --index "$work/$1.patch" || report 3 "the $1 patch does not apply"
}

# The numbers that the expression's first group finds in the output, summed.
total() { sed -nE "s/$1/\1/p" "$work/output" | awk '{n += $1} END {print n + 0}'; }

main() {
    name=$(field name) expect=$(field expect)
    [ -n "$name" ] || { echo "plant.sh: the case has no name" >&2; exit 3; }
    case $expect in pass | fail) ;; *) report 3 "expect is neither pass nor fail" ;; esac
    work=$(mktemp -d)

    # With no seeds a test can pass and have run nothing. Ten thousand run in the nightly
    # alone (CLAUDE.md). A count that sim/lib.rs cannot parse would run the default.
    local seeds
    seeds=$(jq -r 'if has("seeds") then .seeds else "default" end' <<<"$CASE")
    case $seeds in
    default) ;;
    [1-9] | [1-9][0-9] | [1-9][0-9][0-9] | 1000) export ANANKE_SEEDS=$seeds ;;
    *) report 3 "seeds is not a count from 1 to 1000" ;;
    esac

    local says fails
    says=$(jq -r '(.says // [])[]' <<<"$CASE")
    fails=$(jq -r '(.fails // [])[]' <<<"$CASE")
    [ "$expect" = pass ] || [ -n "$says$fails" ] || report 3 "a case that is to fail must name the tests or say what the output shows"

    local args=() build=(test) arg
    read -ra args <<<"$(field test)" || true
    [ ${#args[@]} -gt 0 ] || report 3 "the case names no test"
    for arg in "${args[@]}"; do
        [ "$arg" != -- ] || break
        build+=("$arg")
    done

    apply base "${BASE:-}"
    apply case "$(field patch)"

    echo "== cargo ${build[*]} --no-run"
    cargo "${build[@]}" --no-run || report 3 "the tests do not build"

    echo "== ANANKE_SEEDS=${ANANKE_SEEDS-unset} cargo test ${args[*]}"
    local status=0
    cargo test "${args[@]}" 2>&1 | tee "$work/output" || status=$?

    # libtest's own lines, summed over the binaries that ran. A test that ends its process
    # leaves no totals, so what started is counted apart.
    local started passed failed text
    started=$(total '^running ([0-9]+) tests?$')
    passed=$(total '^.*test result: .* ([0-9]+) passed; .*$')
    failed=$(total '^.*test result: .* ([0-9]+) failed; .*$')
    echo "== exit $status: $started started, $passed passed, $failed failed"
    [ "$started" -gt 0 ] || report 3 "no test ran"

    case $expect in
    pass) [ "$status" -eq 0 ] && [ "$passed" -gt 0 ] || report 1 "NOT AS EXPECTED: exit $status, $passed passed, $failed failed" ;;
    fail) [ "$status" -ne 0 ] || report 1 "NOT CAUGHT: exit 0, $passed passed" ;;
    esac
    while IFS= read -r text; do
        [ -z "$text" ] || grep -qF -- "$text" "$work/output" || report 1 "NOT AS EXPECTED: the output does not say: $text"
    done <<<"$says"
    # The list that ends libtest's output, a name to a line. Another test's output can split
    # the line `test NAME ... FAILED`, so a text in `says` cannot stand for it.
    while IFS= read -r text; do
        [ -z "$text" ] || grep -qxF -- "    $text" "$work/output" || report 1 "NOT AS EXPECTED: this test did not fail: $text"
    done <<<"$fails"
    report 0 "as expected: exit $status, $passed passed, $failed failed"
}

# Bash has read the whole file before this line runs, so a patch may change the file.
main
