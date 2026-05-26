import xml.etree.ElementTree as ET
from config import Config
from glob import glob
from logging import getLogger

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
        format_type = ch.find("sdd:Property", namespaces=ns).find("sdd:Format", namespaces=ns).find("sdd:Type", namespaces=ns).text

        # col_names[local_id] = org_tag
        col_names[local_id] = {
            "org_tag": org_tag,
            "data_type": format_type
        }

    return col_names


def _get_dps(path: str) -> list[str]:
    """
    DP 파일 리스트 (내림차순)정렬해서 가져오기
    """
    pattern = f"{path}/*.xml"
    dp_list = sorted(glob(pattern), reverse=True)

    logger.info(f"👉 Getting DP files from the '{path}'.")
    logger.info(f"   - {len(dp_list)} files were found.")

    return dp_list


def get_dp_map(config: Config) -> list[dict[str, str]]:
    """
    {"local_id": "org_tag"} dict 배열 반환
    """
    dp_dict_list = list()
    path = f"{config.dp_src}/{config.hnum}"
    dp_list = _get_dps(path)

    for path in dp_list:
        dp_map = _parse_DP(path)
        dp_map["TimeStamp(all)"] = "ds_timestamp"
        dp_dict_list.append(dp_map)

    return dp_dict_list
