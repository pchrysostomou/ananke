#!/usr/bin/env bash
# Every check CI runs, in sequence, as one local command. CI green on a pull request's exact
# head is the gate (CLAUDE.md); run this to check a change before it is pushed. `set -e`
# stops at the first failure and `pipefail` makes a failing pipeline count, so a red step
# can never be scrolled past. The tests build in the sweep profile (D-205): release with debug
# assertions and overflow checks on (D-197). In CI the workspace group also builds every
# test target, and runs the tests outside sim/tests and the doctests, in the dev profile.
set -euo pipefail
cd "$(dirname "$0")/.."
export RUSTFLAGS="-D warnings" RUSTDOCFLAGS="-D warnings"
# Sweeps run this many seeds; CI runs 100 and the nightly 10 000 (sim/lib.rs).
failed=0
export ANANKE_SEEDS="${ANANKE_SEEDS:-20}"
cargo fmt --all -- --check || { failed=1; echo 'gate copy: red step: cargo fmt --all -- --check'; }
cargo clippy --workspace --all-targets --all-features -- -D warnings || { failed=1; echo 'gate copy: red step: cargo clippy --workspace --all-targets --all-features -- -D warnings'; }
scripts/check-direct-io.sh || { failed=1; echo 'gate copy: red step: scripts/check-direct-io.sh'; }
cargo doc --workspace --no-deps --all-features || { failed=1; echo 'gate copy: red step: cargo doc --workspace --no-deps --all-features'; }
cargo test --profile sweep --workspace --all-features --all-targets --no-fail-fast || { failed=1; echo 'gate copy: red step: cargo test --profile sweep --workspace --all-features --all-targets'; }
scripts/check-nightly-shards.sh --profile sweep || { failed=1; echo 'gate copy: red step: scripts/check-nightly-shards.sh --profile sweep'; }
cargo test --profile sweep --workspace --all-features --doc --no-fail-fast || { failed=1; echo 'gate copy: red step: cargo test --profile sweep --workspace --all-features --doc'; }
[ "$failed" -eq 0 ] || { echo "gate copy: red, and every step has run"; exit 1; }
echo "gate: green"
