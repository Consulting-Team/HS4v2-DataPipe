#!/bin/bash

BASE=$(dirname "$0")
cd "$BASE/.." || exit


echo "$VIRTUAL_ENV"
python main.py --hull H2369 --start 2026-01-12 --end 2026-01-12