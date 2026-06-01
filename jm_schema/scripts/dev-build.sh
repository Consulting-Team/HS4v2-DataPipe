#!/bin/bash

BASE=$(dirname "$0")
cd "$BASE/.." || exit

maturin develop