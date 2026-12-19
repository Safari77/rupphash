#!/bin/sh
set -e

git fetch origin main
test -z "$(git status --porcelain)" || { echo "Working tree dirty; commit or stash first."; exit 1; }

cargo fmt --check
cargo clippy --all-targets --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
cargo deny check
cargo vet --locked
cargo build --release --bin phdupes
cargo +nightly udeps --all-targets
cargo test
./target/release/phdupes --version

# vetting if feeling lazy:
# cargo vet regenerate exemptions
