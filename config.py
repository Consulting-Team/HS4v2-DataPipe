import os
from dataclasses import dataclass
from datetime import datetime
from dotenv import load_dotenv
from logging import getLogger

load_dotenv()

logger = getLogger("jm_logger")

@dataclass
class Config:
    hnum: str | None = "H0000"
    start: datetime = datetime.now().replace(hour=0, minute=0, second=0)
    end: datetime = datetime.now().replace(hour=23, minute=59, second=59)
    columns: str = "resources/yaml/columns.yaml"

    data_src: str = os.getenv("DATA_SRC")

    @classmethod
    def from_args(cls, args) -> "Config":

        return cls(
            hnum=args.hull if args.hull is not None else cls.hnum,
            start=args.start if args.start is not None else cls.start,
            end=args.end if args.end is not None else cls.end,
            columns=args.columns if args.columns is not None else cls.columns,
        )

    @classmethod
    def display(cls):
        logger.info("🔔 Configurations")
        logger.info(f"   - Hull Number: {cls.hnum}")
        logger.info(f"   - Start Date: {cls.start}")
        logger.info(f"   - End Date: {cls.end}")
        logger.info(f"   - Data Source: {cls.data_src}")
        logger.info(f"   - Working Directory: {os.getcwd()}")
