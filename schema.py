import polars as pl
import xml.etree.ElementTree as ET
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
    # "datetime": pl.Datetime,
    "timestamp": pl.Datetime(time_unit="ms"),
}

# TYPE_MAPPING_IMPALA = {
#     "decimal": "float",
#     "string": "string",
#     "integer": "int",
#     "boolean": "boolean",
#     "timestamp": "timestamp",
# }


# def create_table(db_name: str, table_name: str, location: str, dp_map: pl.DataFrame):
#     """
#     Iceberg 테이블 생성
#     """
#     logger.warning(
#         f"⚠️  Create a new table since {db_name}.{table_name} does not exist."
#     )

#     dp_map = dp_map.with_columns(
#         pl.col("Type").str.to_lowercase().replace(TYPE_MAPPING_IMPALA, default=None)
#     )

#     RESERVED_WORDS = [
#         "condition",
#         "primary",
#         "foreign",
#         "type",
#         "user",
#         "group",
#         "order",
#         "select",
#     ]
#     cols_str = (
#         dp_map.select(
#             pl.concat_str(
#                 # [pl.col("ImpalaTag"), pl.col("Type")], separator="    "
#                 [
#                     pl.when(
#                         pl.col("ImpalaTag").str.to_lowercase().is_in(RESERVED_WORDS)
#                     )
#                     .then(
#                         pl.concat_str([pl.lit("`"), pl.col("ImpalaTag"), pl.lit("`")])
#                     )
#                     .otherwise(pl.col("ImpalaTag")),
#                     pl.col("Type"),
#                 ],
#                 separator="    "
#             ).str.join(delimiter=",\n")
#         )
#     ).item()

#     cols_str = "ds_timestamp    timestamp,\n" + cols_str

#     sql = f"""
#         CREATE TABLE IF NOT EXISTS {db_name}.{table_name} (
#             {cols_str}
#         )
#         PARTITIONED BY SPEC(YEARS(ds_timestamp))
#         STORED AS ICEBERG
#         LOCATION '{location}'
#         TBLPROPERTIES (
#             'format-version' = '2',
#             'write.format.default' = 'parquet',
#             'write.parquet.compression-codec' = 'snappy',
#             'write.sort.order' = 'ds_timestamp',
#             'write.target-file-size-bytes' = '536870912',
#             'history.expire.max-snapshot-age-ms'='86400000', -- 24시간 이상 된 스냅샷 만료
#             'history.expire.min-snapshots-to-keep'='1'       -- 최소 1개의 최신 스냅샷은 유지
#         )
#     """

#     print(sql)

#     return


def parse_DP(dp_path: str) -> dict:
    """
    DP 파일 파싱해서 반환
    """
    # {"key": "local_id", "value": "org_tag"}

    col_names = dict()
    tree = ET.parse(dp_path)

    root = tree.getroot()
    ns = {
        "device": "urn:BLUEONE:DEVICE_DATA_MAP",
        "sdd": "urn:ISO19848:SHIP_DATA_DEFINITION",
    }

    data_ch_list = root.find("sdd:DataChannelList", namespaces=ns)
    data_ch = data_ch_list.findall("sdd:DataChannel", namespaces=ns)

    for ch in data_ch:
        local_id = (
            ch.find("sdd:DataChannelID", namespaces=ns)
            .find("sdd:LocalID", namespaces=ns)
            .text
        )
        device_prop = ch.find("sdd:Property", namespaces=ns).find(
            "device:DeviceProperty", namespaces=ns
        )
        org_tag = device_prop.find("device:OriginTag", namespaces=ns).text
        format_type = (
            ch.find("sdd:Property", namespaces=ns)
            .find("sdd:Format", namespaces=ns)
            .find("sdd:Type", namespaces=ns)
            .text
        )

        # col_names[local_id] = org_tag
        col_names[local_id] = {"org_tag": org_tag, "data_type": format_type}

    # TimeStamp(all)컬럼은 DP 파일에 정의돼있지 않음
    col_names["TimeStamp(all)"] = {"org_tag": "ds_timestamp", "data_type": "Timestamp"}

    return col_names


# def _get_dps(path: str) -> list[str]:
#     """
#     DP 파일 리스트 경로 (내림차순)정렬해서 가져오기
#     """
#     pattern = f"{path}/*.xml"
#     dp_list = sorted(glob(pattern), reverse=True)

#     logger.info(f"👉 Getting DP files from the '{path}'.")
#     logger.info(f"   - {len(dp_list)} DP files were found.")

#     return dp_list


# def get_dp_map(path: str) -> list[dict[str, dict[str, str]]]:
#     """
#     {"local_id": {"org_tag": , "data_type": } dict 배열 반환
#     """
#     dp_dict_list = list()
#     dp_list = _get_dps(path)

#     for path in dp_list:
#         dp_map = parse_DP(path)
#         # dp_map["TimeStamp(all)"] = "ds_timestamp"
#         dp_map["TimeStamp(all)"] = {"org_tag": "ds_timestamp", "data_type": "DateTime"}
#         dp_dict_list.append(dp_map)

#     return dp_dict_list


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
    target_order = ["ds_timestamp"] + [col for col in dp_df["ImpalaTag"] if col is not None]
    # current_df_cols = set(df.columns)
    final_order = [col for col in target_order if col in current_df_cols]

    df = df.select(final_order)

    return df


def read_raw_data(config: Config, dp_map: pl.DataFrame) -> pl.DataFrame:
    """
    입력 폴더에서 원본 zip 파일들을 읽어 데이터프레임으로 반환
    """
    logger.info("👉 Reading raw data files...")
    start_time = perf_counter()

    start = config.start
    end = config.end
    current = start

    # DP 파일 읽기
    # dp_map = parse_DP(config.dp_path)

    while current <= end:
        logger.debug(f"  - {current.strftime("%Y-%m-%d")}")
        yyyy = current.strftime("%Y")
        mm = current.strftime("%m")
        dd = current.strftime("%d")
        pattern = f"{config.data_src}/{config.hnum}/{yyyy}/{mm}/{dd}/*.zip"

        # zip 파일 목록
        zip_files = glob(pattern)

        # csv 파일 읽기
        bound_func = partial(_read_zip_file, dp_df=dp_map)
        with ProcessPoolExecutor(max_workers=32) as executor:
            df_list = list(executor.map(bound_func, zip_files))

        current += timedelta(days=1)

    df = pl.concat(df_list, how="diagonal")

    logger.debug(f"  - elapsed time: {perf_counter() - start_time:.2f} sec")

    return df
