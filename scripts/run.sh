#!/bin/bash

BASE=$(dirname "$0")
cd "$BASE/.." || exit


echo "$VIRTUAL_ENV"
python main.py --hull H2564 --start 2026-05-25 --end 2026-05-25