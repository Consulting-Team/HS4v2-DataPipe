import os
from dataclasses import dataclass
from logging import getLogger
from typing import Any

from dotenv import load_dotenv

load_dotenv()


@dataclass
class Config:
    hnum: Any = None
    # start: Any = None
    # end: Any = None
    date: Any = None
    dp_path: Any = None
    db_name: Any = None

    data_src: str | None = os.getenv("DATA_SRC")
    impala_host: str | None = os.getenv("IMPALA_HOST")
    impala_port: int = int(os.getenv("IMPALA_PORT") or "0")
    impala_user: str | None = os.getenv("IMPALA_USER")
    impala_pwd: str | None = os.getenv("IMPALA_PWD")
    abfs_acc_name: str | None = os.getenv("ABFS_ACC_NAME")
    abfs_key: str | None = os.getenv("ABFS_KEY")
    abfs_protocol: str | None = os.getenv("ABFS_PROTOCOL")
    abfs_container: str | None = os.getenv("ABFS_CONTAINER")
    smtp_host: str | None = os.getenv("SMTP_HOST")
    smtp_port: str | None = os.getenv("SMTP_PORT")
    smtp_sender: str | None = os.getenv("SMTP_SENDER")
    smtp_passwd: str | None = os.getenv("SMTP_PASSWD")

    @classmethod
    def from_args(cls, args) -> "Config":
        return cls(
            hnum=args.hull,
            # start=args.start,
            # end=args.end,
            date=args.date,
            dp_path=args.dp,
            db_name=args.db_name,
        )

    def get_strg_location(self):
        return f"abfss://{self.abfs_container}@{self.abfs_acc_name}.dfs.core.windows.net/user/hive/dsme/ds4_pipe_pivot/{self.hnum}"

    def display(self):
        space = 18
        logger = getLogger("jm_logger")

        logger.info("🔔 Configurations")
        logger.info(f"   - {'Hull Number':<{space}}: {self.hnum}")
        # logger.info(f"   - {'Start Date':<{space}}: {self.start.strftime('%Y-%m-%d')}")
        # logger.info(f"   - {'End Date':<{space}}: {self.end.strftime('%Y-%m-%d')}")
        logger.info(f"   - {'Start Date':<{space}}: {self.date.strftime('%Y-%m-%d')}")
        logger.info(f"   - {'Data Source':<{space}}: {self.data_src}")
        logger.info(f"   - {'DP Path':<{space}}: {self.dp_path}")
        logger.info(f"   - {'Working Directory':<{space}}: {os.getcwd()}")
        logger.info(f"   - {'Impala Host':<{space}}: {self.impala_host}")
        logger.info(f"   - {'Impala Port':<{space}}: {self.impala_port}")
        logger.info(f"   - {'Impala User':<{space}}: {self.impala_user}")
        logger.info(f"   - {'ABFS Account Name':<{space}}: {self.abfs_acc_name}")
        logger.info(f"   - {'ABFS Protocol':<{space}}: {self.abfs_protocol}")
        logger.info(f"   - {'ABFS Container':<{space}}: {self.abfs_container}")
        logger.info(f"   - {'Database Name':<{space}}: {self.db_name}")
