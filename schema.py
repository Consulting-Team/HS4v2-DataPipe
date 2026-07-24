from concurrent.futures import ProcessPoolExecutor
from datetime import timedelta
from functools import partial
from glob import glob
from logging import getLogger
from pathlib import Path
from zipfile import ZipFile

import polars as pl

from config import Config
from connections.abfs import ABFSConn
from connections.impala_conn import ImpalaConn

logger = getLogger("jm_logger")

TYPE_MAPPING = {
    "decimal": pl.Float32,
    "string": pl.String,
    "integer": pl.Int32,
    "boolean": pl.Boolean,
    "timestamp": pl.Datetime(time_unit="ms"),
}


def get_target_table_name(hnum: str) -> str:
    return f"{hnum.lower()}_timeseries"


def _read_zip_file(path: str, dp_df: pl.DataFrame) -> pl.DataFrame | None:
    """
    입력 폴더에서 zip 파일을 읽어 데이터프레임으로 반환
    """
    zip_file = ZipFile(path)
    df: pl.DataFrame | None = None

    for csv in zip_file.filelist:
        fname = csv.filename

        # 확장자가 .csv인지 확인
        if Path(fname).suffix.lower() != ".csv":
            continue

        df = pl.read_csv(
            zip_file.open(fname),
            null_values=["null", "NULL", ""],
        )

    if df is None or df.is_empty():
        logger.warning(f"   - Empty data set: {path}")
        return None

    # raw 데이터 컬럼 셋
    df_col_set = set(df.columns)
    dp_col_set = set(dp_df["LocalID"])

    # dp_map에는 있지만 현재 df에는 없는 누락된 컬럼 계산
    missing_cols = dp_col_set - df_col_set

    # 누락된 컬럼 데이터프레임에 추가
    if missing_cols:
        df = df.with_columns([pl.lit(None).alias(col) for col in missing_cols])

    # 컬럼 재정렬

    # 컬럼 이름 역변환 맵
    rename_dict = dict(zip(dp_df["LocalID"], dp_df["ImpalaTag"]))

    current_df_cols = set(df.columns)
    safe_rename_dict = {
        old: new
        for old, new in rename_dict.items()
        if old in current_df_cols and new is not None
    }
    safe_rename_dict["TimeStamp(all)"] = "ds_timestamp"

    df = df.rename(safe_rename_dict).drop_nulls(subset=["ds_timestamp"])

    # col_map = {ch_id: dp_map[ch_id]["org_tag"] for ch_id in intersection}

    # 데이터프레임 타입 적용
    type_dict = dict(zip(dp_df["ImpalaTag"], dp_df["Type"]))
    type_dict["ds_timestamp"] = "TimeStamp"

    current_df_cols = set(df.columns)
    cast_expressions = []
    for col_name, type_str in type_dict.items():
        if col_name not in current_df_cols or type_str is None:
            continue

        pl_type = TYPE_MAPPING.get(type_str.lower())

        if pl_type:
            cast_expressions.append(pl.col(col_name).cast(pl_type))

    if cast_expressions:
        df = df.with_columns(cast_expressions)

    # 열 정렬
    target_order = ["ds_timestamp"] + [
        col for col in dp_df["ImpalaTag"] if col is not None
    ]
    # current_df_cols = set(df.columns)
    final_order = [col for col in target_order if col in current_df_cols]

    df = df.select(final_order)

    return df


def read_raw_data(
    config: Config, dp_map: pl.DataFrame
) -> list[tuple[str, pl.DataFrame]]:
    """
    원본 zip 파일들을 읽어 데이터프레임으로 반환
    """
    # start = config.start
    # end = config.end
    current = config.date

    data = list()
    logger.debug(f"  - {current.strftime('%Y-%m-%d')}")
    yyyy = current.strftime("%Y")
    mm = current.strftime("%m")
    dd = current.strftime("%d")
    pattern = f"{config.data_src}/{config.hnum}/{yyyy}/{mm}/{dd}/*.zip"

    # zip 파일 목록
    zip_files = glob(pattern)
    # 테스트용
    # zip_files = zip_files[0:2]

    if not zip_files:
        logger.warning(f"⚠️  No zip files found for date: {yyyy}-{mm}-{dd}")
        current += timedelta(days=1)
        return [(f"{yyyy}{mm}{dd}", pl.DataFrame())]

    # csv 파일 읽기
    bound_func = partial(_read_zip_file, dp_df=dp_map)
    with ProcessPoolExecutor(max_workers=8) as executor:
        df_list = list(executor.map(bound_func, zip_files))

    # df = pl.concat(df_list, how="diagonal")
    df = pl.concat([df for df in df_list if df is not None], how="diagonal").unique()
    data.append((f"{yyyy}{mm}{dd}", df))

    current += timedelta(days=1)

    return data


def insert_data(config: Config, conn: ImpalaConn, data: list[tuple[str, pl.DataFrame]]):
    """
    - 데이터프레임을 업로드 하고 임시 테이블로 생성
    - 이후 전체(Target) 테이블에 병합(Merge)
    - data [(date, df),...]
    """

    logger.info("👉 Inserting data.")
    impala_conn = conn
    abfs_conn = ABFSConn(config)

    # 베이스 폴더
    base = config.get_strg_location()  # abfss://data@dsmecdpseoul.dfs.core.windows.net/user/hive/dsme/ds4_pipe_pivot/H0000

    # ? 병렬화 가능?
    for date, df in data:
        # 테이블 이름 - h0000_20260610
        table_name = f"{config.hnum.lower()}_{date}"

        partition = date[0:4]
        logger.debug(f"Partitoin: {partition}: [schema.py:172]")

        # parquet 파일 이름 - h0000_20260610.parquet
        fname = f"{table_name}.parquet"

        # 테이블 위치 - abfss:/data@dsmecdpseoul.dfs.core.windows.net/user/hive/dsme/tmpdata/H2564
        # location = f"{base.rsplit('/', 2)[0]}/tmpdata/{config.hnum}"
        location = f"{base.rsplit('/', 2)[0]}/tmpdata/{config.hnum}/{table_name}"

        # 파일 경로 - abfss:/data@dsmecdpseoul.dfs.core.windows.net/user/hive/dsme/tmpdata/H2564/h0000_20260610.parquet
        file_path = f"{location}/{fname}"

        # 임시 파일 경로가 있을 경우 삭제
        # abfs_conn.remove_dirs(path=file_path)
        abfs_conn.remove_dirs(path=location)

        # 임시 테이블이 있을 경우 삭제
        impala_conn.drop_table(table_name=table_name)

        # 임시 파일 경로 생성
        abfs_conn.make_dirs(path=location)

        # parquet 파일 업로드
        abfs_conn.write_parquet(file_path=file_path, df=df)

        # 임시 테이블 생성
        impala_conn.create_temporary_table(
            table_name=table_name, location=location, df=df
        )

        # 테이블 병합
        target_table_name = get_target_table_name(config.hnum)
        impala_conn.merge_tables(
            {
                "source_db_name": "tmp",
                "source_table_name": table_name,
                "target_db_name": config.db_name,
                "target_table_name": target_table_name,
            }
        )

        # optimize table
        impala_conn.optimize_table(
            db_name=config.db_name, table_name=target_table_name, partition=partition
        )

        # # 임시 데이터 파일 삭제
        # abfs_conn.remove_dirs(path=file_path)
        abfs_conn.remove_dirs(path=location)

        # # 임시 테이블 삭제
        impala_conn.drop_table(table_name=table_name)

    return
