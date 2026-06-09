"""
HS4 2.0 데이터 적재코드
"""

import os
import argparse
import schema
from time import perf_counter
from config import Config
from jm_logger import get_logger
from datetime import date
from connections.impala_conn import ImpalaConn
import jm_schema

# os.environ["POLARS_MAX_THREADS"] = "32"
import polars as pl

logger = None
config = None

def with_python(config: Config):
    start = perf_counter()

    try:
        dp_map: pl.DataFrame = jm_schema.parse_dp(config.dp_path)
        # dp_map = schema.parse_DP(dp_path=config.dp_path)
    except Exception as e:
        logger.error(e)
        raise e

    df = schema.read_raw_data(config, dp_map=dp_map)
    print(df)
    df.write_csv(f"out/{config.hnum}_python3.csv")

    print(f"Elapsed Time: {perf_counter() - start:.2f} sec")

    return

def with_pyo3(config: Config):
    # PYO3 모듈을 이요한 데이터 처리
    start = perf_counter()

    try:
        dp_map: pl.DataFrame = jm_schema.parse_dp(config.dp_path)
    except Exception as e:
        logger.error(e)
        raise e

    df: pl.DataFrame = jm_schema.load_csv_from_zips(config, dp_map)  # pyo3
    print(df)
    df.write_csv(f"out/{config.hnum}_pyo3.csv")

    print(f"Elapsed Time: {perf_counter() - start:.2f} sec")

    return


def main():
    config.display()

    # 데이터가 적재될 database와 table 이름 정의
    db_name = config.db_name
    table_name = f"{config.hnum}_timeseries"

    # DP 파싱
    # try:
    #     dp_map: pl.DataFrame = jm_schema.parse_dp(config.dp_path)
    #     # dp_map = schema.parse_DP(config.dp_path)
    # except Exception as e:
    #     logger.error(e)
    #     raise e

    # impalaDB 연결
    impala_conn = ImpalaConn(config)

    # 테이블 존재여부 확인 및 생성
    # if not impala_conn.table_exists(db_name=db_name, table_name=table_name):
    #     impala_conn.create_table(
    #         db_name=db_name,
    #         table_name=table_name,
    #         location=config.get_strg_location(),
    #         dp_map=dp_map,
    #     )

    # 데이터파일 읽기 테스트
    # df = schema.read_raw_data(config, dp_map=dp_map)

    with_pyo3(config=config)
    # with_python(config=config)

    # Azure 오브젝트 스토리지에 parquet로 저장

    # 임시 테이블 생성

    # 임시 테이블 / 타겟 테이블 merge

    # 임시 테이블 / parquet 삭제

    # df.write_csv(f"out/{config.hnum}_{config.start.strftime("%Y%m%d")}.csv")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Data extraction from raw data file.")
    parser.add_argument("--hull", type=str, required=True, help="Hull Number (H0000)")
    parser.add_argument(
        "--start",
        type=date.fromisoformat,
        required=True,
        help="Start Date (2026-05-11)",
    )
    parser.add_argument(
        "--end", type=date.fromisoformat, required=True, help="End Date (2026-05-12)"
    )
    parser.add_argument("--dp", type=str, required=True, help="Path to the DP. (xml)")
    parser.add_argument(
        "--db_name", type=str, required=True, help="The name of Database"
    )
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
