import os
from dataclasses import dataclass
from datetime import date
from dotenv import load_dotenv
from logging import getLogger

load_dotenv()


@dataclass
class Config:
    hnum: str | None = "H0000"
    start: date | None = None
    end: date | None = None
    # columns: str = "resources/yaml/columns.yaml"
    dp_path: str | None = None

    data_src: str = os.getenv("DATA_SRC")
    # dp_src: str = os.getenv("DP_SRC")

    @classmethod
    def from_args(cls, args) -> "Config":
        return cls(
            hnum=args.hull if args.hull is not None else cls.hnum,
            start=args.start if args.start is not None else cls.start,
            end=args.end if args.end is not None else cls.end,
            # columns = args.columns if args.columns is not None else cls.columns,
            dp_path = args.dp if args.dp is not None else cls.dp_path,
        )

    def display(self):
        space = 18
        logger = getLogger("jm_logger")

        logger.info("🔔 Configurations")
        logger.info(f"   - {'Hull Number':<{space}}: {self.hnum}")
        logger.info(f"   - {'Start Date':<{space}}: {self.start.strftime('%Y-%m-%d')}")
        logger.info(f"   - {'End Date':<{space}}: {self.end.strftime('%Y-%m-%d')}")
        logger.info(f"   - {'Data Source':<{space}}: {self.data_src}")
        logger.info(f"   - {'DP Path':<{space}}: {self.dp_path}")
        logger.info(f"   - {'Working Directory':<{space}}: {os.getcwd()}")
