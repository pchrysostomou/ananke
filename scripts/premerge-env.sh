#!/usr/bin/env bash
# The environment record of D-154's proof, on stdout: one line for each exported RUST*,
# CARGO* and ANANKE* variable that bash lists, in name order. scripts/premerge.sh and
# scripts/nightly.sh take it themselves, after their own exports and before cargo, into the
# file that PREMERGE_ENV_RECORD names, so it gives the environment cargo runs in: the local
# run's record (D-154, the proof's step 2) and each premerge job's env.txt on GitHub
# (.github/workflows/nightly.yml). PREMERGE_ENV_RECORD is outside the three families, so it
# never records itself.
#
# What it writes. A value is written only if this fixed vocabulary allows it, and that is
# checked before anything is written:
#
#   RUSTFLAGS                                -D warnings, exactly
#   ANANKE_SEEDS, ANANKE_RELEASED_SEEDS,     digits only, 1 to 9 of them
#   ANANKE_DEEP_SEEDS, CARGO_BUILD_JOBS,
#   RUST_TEST_THREADS, RUST_MIN_STACK
#   CARGO_TERM_COLOR                         auto, always or never
#   CARGO_INCREMENTAL, RUST_TEST_NOCAPTURE   0 or 1
#   RUST_BACKTRACE, RUST_LIB_BACKTRACE       0, 1, full or short
#
# Such a variable is written NAME=value. One of those names with any other value, one that
# spans lines included, is written `unexpected: NAME`. Every other name of the three
# families is written `unlisted: NAME`, whatever its value: RUSTDOCFLAGS,
# CARGO_ENCODED_RUSTFLAGS, CARGO_BUILD_RUSTFLAGS, CARGO_BUILD_TARGET, every CARGO_PROFILE_*,
# RUSTUP_TOOLCHAIN, RUST_LOG, the paths (CARGO_HOME, CARGO_TARGET_DIR, RUSTC_WRAPPER and the
# rest) and the tokens (CARGO_REGISTRY_TOKEN, CARGO_REGISTRIES_<NAME>_TOKEN). The proof
# expects neither form and fails on either, naming the variable alone. With no such
# variable exported it writes nothing, and the proof fails that record for lacking its
# settings.
#
# Why. The record goes to GitHub, in a public artifact and in the proof's report, and
# CONTRIBUTING.md forbids copying environment dumps, tokens or home-directory paths there.
# Holding back paths and tokens is not enough: a free-form flag or profile setting can
# carry private text in ordinary letters and digits, so no value outside the vocabulary is
# written at all (Astra's reviews: #266, 7892160908; PR #339, 7894139024 and 7894198197).
#
# It propagates failures. It runs under `set -euo pipefail`, takes the sorted names in its
# own shell rather than in a pipeline's subshell, builds the whole record before writing
# any of it, and checks that write. So a failed listing or sort, or a write its stdout
# rejects, makes it exit nonzero, and the calling script with it. It reads bash's own list
# of exported variables, not `env`'s output, which a value with a newline in it would split.
set -euo pipefail
# In the C locale a character is a byte. In an EUC locale a name that ends in the first half
# of a two-byte character would take the newline after it, and the next name with it.
LC_ALL=C

# Whether $2 is a value that the vocabulary $1 allows.
allowed() {
    case "$1" in
        flags) case "$2" in '-D warnings') return 0 ;; esac ;;
        # 1 to 9 digits: not empty, no other character, and not ten characters or more.
        count) case "$2" in '' | *[!0123456789]* | ??????????*) ;; *) return 0 ;; esac ;;
        colour) case "$2" in auto | always | never) return 0 ;; esac ;;
        switch) case "$2" in 0 | 1) return 0 ;; esac ;;
        backtrace) case "$2" in 0 | 1 | full | short) return 0 ;; esac ;;
    esac
    return 1
}

names=$(compgen -e | LC_ALL=C sort) || exit 1
# One name a line, and never a pattern: bash 3.2 lists a name that is not an identifier, such
# as RUST*X, as the environment gives it. Newer versions pass such a name on to cargo without
# listing it, so there it goes unrecorded. No code here reads one.
IFS=$'\n'
set -f
record=
for name in $names; do
    case "$name" in
        RUSTFLAGS) vocabulary=flags ;;
        ANANKE_SEEDS | ANANKE_RELEASED_SEEDS | ANANKE_DEEP_SEEDS) vocabulary=count ;;
        CARGO_BUILD_JOBS | RUST_TEST_THREADS | RUST_MIN_STACK) vocabulary=count ;;
        CARGO_TERM_COLOR) vocabulary=colour ;;
        CARGO_INCREMENTAL | RUST_TEST_NOCAPTURE) vocabulary=switch ;;
        RUST_BACKTRACE | RUST_LIB_BACKTRACE) vocabulary=backtrace ;;
        RUST* | CARGO* | ANANKE*) vocabulary=none ;;
        *) continue ;;
    esac
    if [ "$vocabulary" = none ]; then
        record="${record}unlisted: $name"$'\n'
    elif allowed "$vocabulary" "${!name}"; then
        record="$record$name=${!name}"$'\n'
    else
        record="${record}unexpected: $name"$'\n'
    fi
done
printf '%s' "$record" || exit 1
