import logging
import sys
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path

import colorlog


def get_logger(path: str, level: int = logging.DEBUG) -> logging.Logger:
    """
    프로젝트 글로벌 로거 설정 및 반환
    """
    logger = logging.getLogger("jm_logger")
    # [중요] 이미 핸들러가 등록되어 있다면 설정을 건너뛰고 기존 로거 반환 (중복 출력 방지)
    if logger.hasHandlers():
        return logger

    logger.setLevel(level)

    log_path = Path(path)
    # 로그 파일 저장 폴더 생성
    log_path.parent.mkdir(parents=True, exist_ok=True)

    # 로그 포맷 설정
    formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(message)s [%(filename)s:%(lineno)d]",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    coloredFormatter = colorlog.ColoredFormatter(
        "%(log_color)s%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        log_colors={
            "DEBUG": "cyan",
            "INFO": "green",
            "WARNING": "yellow",
            "ERROR": "red",
            "CRITICAL": "bold_red",
        },
        # stream=sys.stdout
    )

    # 파일 핸들러 세팅
    file_handler = TimedRotatingFileHandler(
        log_path, when="midnight", interval=1, backupCount=14, encoding="utf-8"
    )
    file_handler.setFormatter(formatter)
    file_handler.setLevel(level)

    # 콘솔 핸들러 세팅
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(coloredFormatter)
    console_handler.setLevel(level)

    # 핸들러 추가
    logger.addHandler(console_handler)
    logger.addHandler(file_handler)

    return logger
