import polars as pl
import xml.etree.ElementTree as ET
from connections.impala_conn import ImpalaConn
from connections.abfs import ABFSConn
from time import perf_counter
from datetime import timedelta
from functools import partial
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor
from config import Config
from glob import glob
from logging import getLogger
from zipfile import ZipFile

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


# def parse_DP(dp_path: str) -> dict:
#     """
#     DP 파일 파싱해서 반환
#     """
#     # {"key": "local_id", "value": "org_tag"}

#     col_names = dict()
#     tree = ET.parse(dp_path)

#     root = tree.getroot()
#     ns = {
#         "device": "urn:BLUEONE:DEVICE_DATA_MAP",
#         "sdd": "urn:ISO19848:SHIP_DATA_DEFINITION",
#     }

#     data_ch_list = root.find("sdd:DataChannelList", namespaces=ns)
#     data_ch = data_ch_list.findall("sdd:DataChannel", namespaces=ns)

#     for ch in data_ch:
#         local_id = (
#             ch.find("sdd:DataChannelID", namespaces=ns)
#             .find("sdd:LocalID", namespaces=ns)
#             .text
#         )
#         device_prop = ch.find("sdd:Property", namespaces=ns).find(
#             "device:DeviceProperty", namespaces=ns
#         )
#         org_tag = device_prop.find("device:OriginTag", namespaces=ns).text
#         format_type = (
#             ch.find("sdd:Property", namespaces=ns)
#             .find("sdd:Format", namespaces=ns)
#             .find("sdd:Type", namespaces=ns)
#             .text
#         )

#         # col_names[local_id] = org_tag
#         col_names[local_id] = {"org_tag": org_tag, "data_type": format_type}

#     # TimeStamp(all)컬럼은 DP 파일에 정의돼있지 않음
#     col_names["TimeStamp(all)"] = {"org_tag": "ds_timestamp", "data_type": "Timestamp"}

#     return col_names


def _read_zip_file(path: str, dp_df: pl.DataFrame) -> pl.DataFrame | None:
    """
    입력 폴더에서 zip 파일을 읽어 데이터프레임으로 반환
    """
    zip_file = ZipFile(path)
    df: pl.DataFrame = None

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


def read_raw_data(config: Config, dp_map: pl.DataFrame) -> tuple[str, pl.DataFrame]:
    """
    원본 zip 파일들을 읽어 데이터프레임으로 반환
    """
    start = config.start
    end = config.end
    current = start

    data = list()

    while current <= end:
        logger.debug(f"  - {current.strftime("%Y-%m-%d")}")
        yyyy = current.strftime("%Y")
        mm = current.strftime("%m")
        dd = current.strftime("%d")
        pattern = f"{config.data_src}/{config.hnum}/{yyyy}/{mm}/{dd}/*.zip"

        # zip 파일 목록
        zip_files = glob(pattern)

        if not zip_files:
            logger.warning(f"⚠️  No zip files found for date: {yyyy}-{mm}-{dd} Skip to next date")
            current += timedelta(days=1)
            continue
        # zip_files = zip_files[0:2]  # 테스트 용

        # csv 파일 읽기
        bound_func = partial(_read_zip_file, dp_df=dp_map)
        with ProcessPoolExecutor(max_workers=32) as executor:
            df_list = list(executor.map(bound_func, zip_files))

        df = pl.concat(df_list, how="diagonal")
        data.append((f"{yyyy}{mm}{dd}", df))

        current += timedelta(days=1)

    return data


def create_temporary_table(
    config: Config, conn: ImpalaConn, data: list[tuple[str, pl.DataFrame]]
):
    """
    - 데이터프레임을 업로드 하고 임시 테이블로 생성
    - 향후 전체(Target) 테이블에 병합(Merge)
    - data [(date, df),...]
    """

    impala_conn = conn
    abfs_conn = ABFSConn(config)

    # 베이스 폴더
    base = (
        config.get_strg_location()
    )  # abfss://data@dsmecdpseoul.dfs.core.windows.net/user/hive/dsme/ds4_pipe_pivot/H0000

    #? 병렬화 가능?
    for date, df in data:
        # 테이블 이름 - h0000_20260610
        table_name = f"{config.hnum.lower()}_{date}"

        # parquet 파일 이름 - h0000_20260610.parquet
        fname = f"{table_name}.parquet"

        # 테이블 위치 - abfss:/data@dsmecdpseoul.dfs.core.windows.net/user/hive/dsme/tmpdata/H2564
        location = f"{base.rsplit('/', 2)[0]}/tmpdata/{config.hnum}"

        # 파일 경로 - abfss:/data@dsmecdpseoul.dfs.core.windows.net/user/hive/dsme/tmpdata/H2564/h0000_20260610.parquet
        file_path = f"{location}/{fname}"

        # 임시 파일 경로가 있을 경우 삭제
        abfs_conn.remove_dirs(path=file_path)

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
        impala_conn.merge_tables(
            {
                "source_db_name": "tmp",
                "source_table_name": table_name,
                "target_db_name": config.db_name,
                "target_table_name": get_target_table_name(config.hnum),
            }
        )

        # 임시 데이터 파일 삭제
        # abfs_conn.remove_dirs(path=file_path)

        # 임시 테이블 삭제
        impala_conn.drop_table(table_name=table_name)

    return
