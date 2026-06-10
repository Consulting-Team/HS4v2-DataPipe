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

os.environ["POLARS_MAX_THREADS"] = "32"
import polars as pl

logger = None
config = None


def parse_data_files(
    config: Config, dp_map: pl.DataFrame, opt: int = 0
) -> tuple[str, pl.DataFrame]:
    """
    데이터파일 파싱
    """

    try:
        start = perf_counter()

        # 데이터파일 파싱
        match opt:
            case 0:
                # 파이썬 polars + ProcessPoolExecutor를 이용한 데이터파일 파싱
                logger.info("👉 Parsing data files with the schema module.")
                data = schema.read_raw_data(config, dp_map=dp_map)  # python
            case 1:
                # PYO3를 이용한 데이터파일 파싱
                logger.info("👉 Parsing data files with the jm_schema module.")

                #!-------------------------------------------------#
                # todo: tuple[str, pl.DataFrame] 반환 하도록 수정 필요 #
                #!-------------------------------------------------#
                data = jm_schema.load_csv_from_zips(config, dp_map)  # pyo3
            case _:
                err_msg = f"Not available option {opt}."
                logger.error(err_msg)
                raise ValueError(err_msg)

        logger.debug(f"  - Elapsed Time: {perf_counter() - start:.2f} sec")

        return data
    except Exception as e:
        logger.error(e)
        raise e


def parse_DP(path: str) -> pl.DataFrame:
    """
    DP 파일 데이터프레임으로 파싱해서 반환
    """
    try:
        dp_df = jm_schema.parse_dp(path)

        return dp_df
    except Exception as e:
        logger.error(e)
        raise e


def main():
    config.display()

    # 데이터가 적재될 database와 table 이름 정의
    db_name = config.db_name
    table_name = schema.get_target_table_name(config.hnum)

    # impalaDB 연결
    impala_conn = ImpalaConn(config)

    # DP 데이터프레임으로 파싱
    dp_df = parse_DP(config.dp_path)

    # 테이블 존재여부 확인 및 생성
    if not impala_conn.table_exists(db_name=db_name, table_name=table_name):
        impala_conn.create_table(
            db_name=db_name,
            table_name=table_name,
            location=config.get_strg_location(),
            dp_map=dp_df,
        )

    # 데이터파일 읽기
    data: list[tuple[str, pl.DataFrame]] = parse_data_files(config=config, dp_map=dp_df)

    # 임시 테이블 생성
    schema.create_temporary_table(config=config, conn=impala_conn, data=data)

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

    logger.info(f"End Program - Elapsed Time: {perf_counter() - start:.2f} sec")
