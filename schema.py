import polars as pl
import xml.etree.ElementTree as ET
from time import perf_counter
from datetime import timedelta
from functools import partial
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from config import Config
from glob import glob
from logging import getLogger
from zipfile import ZipFile

logger = getLogger("jm_logger")


def _parse_DP(dp_path: str) -> dict:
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

    return col_names


def _get_dps(path: str) -> list[str]:
    """
    DP 파일 리스트 경로 (내림차순)정렬해서 가져오기
    """
    pattern = f"{path}/*.xml"
    dp_list = sorted(glob(pattern), reverse=True)

    logger.info(f"👉 Getting DP files from the '{path}'.")
    logger.info(f"   - {len(dp_list)} DP files were found.")

    return dp_list


def get_dp_map(path: str) -> list[dict[str, dict[str, str]]]:
    """
    {"local_id": {"org_tag": , "data_type": } dict 배열 반환
    """
    dp_dict_list = list()
    dp_list = _get_dps(path)

    for path in dp_list:
        dp_map = _parse_DP(path)
        dp_map["TimeStamp(all)"] = "ds_timestamp"
        dp_dict_list.append(dp_map)

    return dp_dict_list


def _read_zip_file(path: str, dp_map: dict) -> pl.DataFrame | None:
    """
    입력 폴더에서 zip 파일을 읽어 데이터프레임으로 반환
    """
    zip_file = ZipFile(path)

    df: pl.DataFrame = None

    for csv in zip_file.filelist:
        fname = csv.filename

        # 확장자가 .csv인지 확인
        if Path(fname).suffix != ".csv":
            continue

        df = pl.read_csv(zip_file.open(fname))

    if df.is_empty():
        logger.warning(f"   - Empty data: {path}")
        return None

    # 컬럼 이름 변경
    print(dp_map["test"])

    return df


# def _rename_cols(df: pl.DataFrame) -> pl.DataFrame:
#     """
#     입력된 데이터프레임 컬럼 이름 변경
#     """

#     return


def read_raw_data(config: Config) -> pl.DataFrame:
    """
    입력 폴더에서 원본 zip 파일들을 읽어 데이터프레임으로 반환
    """
    logger.info("👉 Reading raw data files...")
    start_time = perf_counter()

    start = config.start
    end = config.end
    current = start

    while current <= end:
        logger.debug(f"  - {current.strftime("%Y-%m-%d")}")
        yyyy = current.strftime("%Y")
        mm = current.strftime("%m")
        dd = current.strftime("%d")
        pattern = f"{config.data_src}/{config.hnum}/{yyyy}/{mm}/{dd}/*.zip"

        # zip 파일 목록
        zip_files = glob(pattern)

        # csv 파일 읽기
        bound_func = partial(_read_zip_file, dp_map={"test": "item"})
        with ThreadPoolExecutor(max_workers=32) as executor:
            df_list = list(executor.map(bound_func, zip_files))

        current += timedelta(days=1)

    logger.debug(f"  - elapsed time: {perf_counter() - start_time:.2f} sec")

    return
