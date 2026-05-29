"""
HS4 2.0 데이터 적재코드
"""

import os
import argparse
import schema
import zipfile

# os.environ["POLARS_MAX_THREADS"] = "1"
import polars as pl
from time import perf_counter
from pathlib import Path
from glob import glob
from config import Config
from jm_logger import get_logger
from datetime import timedelta, date

logger = None
config = None

TYPE_MAPPING = {
    "decimal": pl.Float32,
    "string": pl.String,
    "integer": pl.Int32,
    "boolean": pl.Boolean,
}


def main():
    config.display()

    # DP 맵 리스트 가져오기
    dp_path = f"{config.dp_src}/{config.hnum}"
    dp_map_list = schema.get_dp_map(path=dp_path)

    # 데이터파일 읽기 테스트
    # current = config.start
    # yyyy = current.strftime("%Y")
    # mm = current.strftime("%m")
    # dd = current.strftime("%d")
    # df = schema.read_raw_data(f"{config.data_src}/{config.hnum}/{yyyy}/{mm}/{dd}")
    df = schema.read_raw_data(config)

    print()


# def get_raw_data(dp_map_list: list[dict[str, str]]) -> pl.DataFrame | None:
#     """
#     원본 파일로부터 데이터 읽어서 데이터프레임 배열로 반환
#     """
#     logger.info(f"👉 Getting raw data...")
#     start_time = perf_counter()
#     start = config.start
#     end = config.end
#     current = start

#     # todo futures 병렬 파일 읽기 적용

#     dfs = list()

#     while current <= end:
#         # logger.debug(current.strftime("%Y-%m-%d"))
#         yyyy = current.strftime("%Y")
#         mm = current.strftime("%m")
#         dd = current.strftime("%d")
#         pattern = f"{config.data_src}/{config.hnum}/{yyyy}/{mm}/{dd}/*.zip"

#         # zip 파일 리스트
#         files = sorted(glob(pattern))
#         if not files:
#             logger.info(f"   - No data files found on {current.strftime('%Y-%m-%d')}")
#             current += timedelta(days=1)
#             continue

#         # for file in files[0:2]:
#         for file in files:
#             with zipfile.ZipFile(file) as zip_file:
#                 for csv in zip_file.filelist:
#                     fname = csv.filename
#                     logger.debug(fname)
#                     # extension = Path(fname).suffix

#                     if Path(fname).suffix != ".csv":
#                         continue

#                     # 메모리 효율을 위해 바이트 스트림 생성
#                     csv_bytes = zip_file.read(fname)

#                     # raw 데이터 컬럼 셋
#                     df = pl.read_csv(
#                         csv_bytes,
#                         null_values=["null", "NULL", ""],
#                     )
#                     df_cols = set(df.columns)

#                     # DP 파일 컬럼 셋
#                     dp_cols = set()
#                     final_dp_map = dict()

#                     # 컬럼 이름 역변환
#                     for i, dp_map in enumerate(dp_map_list):
#                         dp_cols.update(set(dp_map.keys()))
#                         final_dp_map.update(dp_map)

#                         unmapped_cols = df_cols - dp_cols

#                         if unmapped_cols == set():
#                             # logger.debug(f"{i} - break")
#                             break

#                     if unmapped_cols:
#                         err_msg = "Columns not in DP file found"
#                         logger.error(err_msg)
#                         for col in sorted(df_cols - dp_cols):
#                             logger.error(f"   - {col}")
#                         raise ValueError(err_msg)

#                     # 원본 파일에 있는 컬럼만 추출 (df에 없는 열 이름 변경 시도할 경우 에러 발생)
#                     cleaned_dict = {
#                         key: val.get("org_tag")
#                         for key, val in final_dp_map.items()
#                         if isinstance(val, dict) and key in df_cols
#                     }

#                     # 모든 열이 null인 행 삭제 및 컬럼 이름 변경
#                     df_filtered = df.filter(
#                         ~pl.all_horizontal(pl.all().is_null())
#                     ).rename(cleaned_dict)

#                     # todo: 스키마 생성
#                     cleaned_schema = {
#                         val.get("org_tag"): TYPE_MAPPING.get(
#                             str(val["data_type"]).lower(), pl.String
#                         )
#                         for key, val in final_dp_map.items()
#                         if isinstance(val, dict) and key in df_cols
#                     }

#                     # 스키마 적용
#                     df_casted = df_filtered.cast(cleaned_schema)

#                     # 일괄 concat을 위해 배열 저장
#                     dfs.append(df_casted)

#         current += timedelta(days=1)

#     # 데이터 취합
#     if not dfs:
#         return None
#     combined_df = pl.concat(dfs, how="diagonal")

#     print(f"Elapsed Time: {perf_counter() - start_time:.2f} sec")

#     # 테스트 출력
#     # print("테스트 출력 중")
#     # combined_df.write_csv("test.csv")

#     return combined_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Data extraction from raw data file.")
    parser.add_argument("--hull", type=str, help="Hull Number (H0000)")
    parser.add_argument(
        "--start", type=date.fromisoformat, help="Start Date (2026-05-11)"
    )
    parser.add_argument("--end", type=date.fromisoformat, help="End Date (2026-05-12)")
    parser.add_argument(
        "--columns", type=str, help="Path to the column definition file. (yaml)"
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
    initialize()

    main()
