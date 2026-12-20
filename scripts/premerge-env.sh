#!/usr/bin/env bash
# The environment record of D-154's proof: the RUST*, CARGO* and ANANKE* variables a
# premerge run starts in, one line each, in name order, on stdout. Each job of the premerge
# tier ends its settings.txt with it (.github/workflows/nightly.yml), and the local run
# writes it beside its head (D-154, the proof's step 2), so both sides use one rule.
#
# A value is written only for the settings listed below, which hold no secret: the record
# goes to GitHub, in a public artifact and in the proof's report, and AGENTS.md §3 forbids
# copying an environment dump or a token there. CARGO* covers cargo's registry tokens
# (CARGO_REGISTRY_TOKEN, CARGO_REGISTRIES_<NAME>_TOKEN). Paths are not listed either, since
# a path can carry a user name: CARGO_HOME, CARGO_TARGET_DIR, CARGO_BUILD_TARGET_DIR, RUSTC,
# RUSTC_WRAPPER, RUSTC_WORKSPACE_WRAPPER, RUSTDOC and RUSTUP_HOME. Any other variable of
# the three families is written as its name alone, `unlisted: NAME`, and a listed one whose
# value spans lines as `multiline: NAME`, so that each line is one variable. The proof fails
# on any name written alone and prints only the name (D-154; Astra's review, #266,
# 7892160908).
#
# It reads bash's own list of exported variables, not `env`'s output, which a value with a
# newline in it would split. It exits 0 whatever it finds, so there is no `set -e`: the
# record is judged by the proof's comparison, not here.
set -u

# The listed settings: the seed counts the code reads (sim/lib.rs), the compiler's flags,
# cargo's target, jobs, incremental builds, colour and profiles, the toolchain's name, and
# the backtrace, thread-stack, test-harness and logging settings.
listed() {
    case "$1" in
        ANANKE_SEEDS | ANANKE_RELEASED_SEEDS | ANANKE_DEEP_SEEDS) return 0 ;;
        RUSTFLAGS | RUSTDOCFLAGS) return 0 ;;
        CARGO_ENCODED_RUSTFLAGS | CARGO_BUILD_RUSTFLAGS) return 0 ;;
        CARGO_BUILD_TARGET | CARGO_BUILD_JOBS) return 0 ;;
        CARGO_INCREMENTAL | CARGO_TERM_COLOR) return 0 ;;
        CARGO_PROFILE_*) return 0 ;;
        RUSTUP_TOOLCHAIN) return 0 ;;
        RUST_BACKTRACE | RUST_LIB_BACKTRACE) return 0 ;;
        RUST_TEST_THREADS | RUST_TEST_NOCAPTURE) return 0 ;;
        RUST_MIN_STACK | RUST_LOG) return 0 ;;
    esac
    return 1
}

compgen -e | LC_ALL=C sort | while IFS= read -r name; do
    case "$name" in
        RUST* | CARGO* | ANANKE*) ;;
        *) continue ;;
    esac
    if ! listed "$name"; then
        printf 'unlisted: %s\n' "$name"
        continue
    fi
    value=${!name-}
    if [[ $value == *$'\n'* ]]; then
        printf 'multiline: %s\n' "$name"
    else
        printf '%s=%s\n' "$name" "$value"
    fi
done
exit 0
