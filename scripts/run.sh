#!/bin/bash

BASE=$(dirname "$0")
cd "$BASE/.." || exit


echo "$VIRTUAL_ENV"
python main.py --hull H2369 --start 2025-05-11 --end 2025-05-11