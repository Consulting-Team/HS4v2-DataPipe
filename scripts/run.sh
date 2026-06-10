#!/bin/bash

BASE=$(dirname "$0")
cd "$BASE/.." || exit


echo "$VIRTUAL_ENV"

python main.py \
--hull H2564 \
--start 2026-05-25 \
--end   2026-05-26 \
--dp "resources/H2564/DP_IMO9986116_20251231114902.xml" \
--db_name sk

# python main.py \
# --hull H2564 \
# --start 2025-12-31 \
# --end 2025-12-31 \
# --dp "resources/H2564/DP_IMO9986116_20251231114902.xml" \
# --db_name sk