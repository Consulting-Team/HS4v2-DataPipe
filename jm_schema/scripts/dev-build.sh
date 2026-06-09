#!/bin/bash

BASE=$(dirname "$0")
cd "$BASE/.." || exit

# export CARGO_TARGET_DIR="target"
# cargo clippy --target-dir target/clippy

maturin develop
# maturin develop --release