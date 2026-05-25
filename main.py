"""
HS4 2.0 데이터 적재코드
"""

import polars as pl
import argparse
import schema
import zipfile
from pathlib import Path
from glob import glob
from config import Config
from jm_logger import get_logger
from datetime import timedelta, date

logger = None
config = None


def main():
    config.display()

    # DP 맵 리스트 가져오기
    dp_map_list = schema.get_dp_map(config)

    # 데이터 파일 리스트 가져오기
    df = get_raw_data(dp_map_list)

    print()


def get_raw_data(dp_map_list: list[dict[str, str]]) -> pl.DataFrame:
    """
    원본 파일로부터 데이터 읽어서 데이터프레임 배열로 반환
    """
    start = config.start
    end = config.end
    current = start

    while current <= end:
        logger.debug(current.strftime("%Y-%m-%d"))
        yyyy = current.strftime("%Y")
        mm = current.strftime("%m")
        dd = current.strftime("%d")
        pattern = f"{config.data_src}/{config.hnum}/{yyyy}/{mm}/{dd}/*.zip"

        # zip 파일 리스트
        files = glob(pattern)

        for file in files[0:2]:
            with zipfile.ZipFile(file) as zip_file:
                for csv in zip_file.filelist:
                    fname = csv.filename
                    extension = Path(fname).suffix
                    if extension.lower() == ".csv":
                        df = pl.read_csv(zip_file.open(fname)).filter(
                            # 모든 값이 null인 행 삭제
                            ~pl.all_horizontal(pl.all().is_null())
                        )

                        df_cols = set(df.columns)
                        dp_cols = set()

                        for dp_map in dp_map_list:
                            dp_cols.update(set(dp_map))

                            if df_cols - dp_cols == set():
                                logger.debug("break loop")
                                break
                        # 원본 태그 이름으로 변경

        current += timedelta(days=1)

    data_path = config.data_src

    return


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
