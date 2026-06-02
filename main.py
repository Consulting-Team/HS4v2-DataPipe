"""
HS4 2.0 데이터 적재코드
"""

import argparse
import schema
from time import perf_counter
from config import Config
from jm_logger import get_logger
from datetime import date
from jm_schema import load_csv_from_zips

logger = None
config = None


def main():
    config.display()

    # DP 파싱
    dp_map = schema.parse_DP(config.dp_path)

    # 테이블 존재여부 확인 및 생성

    # 데이터파일 읽기 테스트
    # df = schema.read_raw_data(config, dp_map=dp_map)
    load_csv_from_zips(config)

    # Azure 오브젝트 스토리지에 parquet로 저장

    # 임시 테이블 생성

    # 임시 테이블 / 타겟 테이블 merge

    # 임시 테이블 / parquet 삭제

    # df.write_csv(f"out/{config.hnum}_{config.start.strftime("%Y%m%d")}.csv")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Data extraction from raw data file.")
    parser.add_argument("--hull", type=str, help="Hull Number (H0000)")
    parser.add_argument(
        "--start", type=date.fromisoformat, help="Start Date (2026-05-11)"
    )
    parser.add_argument("--end", type=date.fromisoformat, help="End Date (2026-05-12)")
    parser.add_argument("--dp", type=str, help="Path to the DP. (xml)")
    args = parser.parse_args()

    return args


def initialize():
    """
    프로그램 초기화
     - 로거 세팅
     - conifg 세팅
    """
    global logger, config

    args = parse_args()
    config = Config.from_args(args)
    logger = get_logger(f"logs/{config.hnum}/{config.hnum}.log")

    sep = "-" * 80
    logger.info(f"{sep}")


if __name__ == "__main__":
    start = perf_counter()
    initialize()

    main()

    logger.info(f"{perf_counter() - start:.2f} sec")
