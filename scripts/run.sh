#!/bin/bash

BASE=$(dirname "$0")
cd "$BASE/.." || exit

python main.py \
--hull H0000 \
--start 2025-05-24 \
--end 2025-05-24