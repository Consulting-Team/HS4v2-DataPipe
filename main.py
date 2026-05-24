"""
HS4 2.0 데이터 적재코드
"""

import polars as pl
import argparse
from jm_logger import get_logger
from config import Config

logger = None

def main():
    global logger

    config = Config.from_args(parse_args())
    logger = get_logger(f"logs/{config.hnum}/{config.hnum}.log")

    sep = "-" * 80
    logger.info(f"{sep}")

    config.display()

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Data extraction from raw data file.")
    parser.add_argument("--hull", type=str, help="Hull Number (H0000)")
    parser.add_argument("--start", type=str, help="Start Date (2026-05-11)")
    parser.add_argument("--end", type=str, help="End Date (2026-05-12)")
    parser.add_argument("--columns", type=str, help="Path to the column definition file. (yaml)")
    args = parser.parse_args()

    return args


if __name__ == "__main__":

    main()
