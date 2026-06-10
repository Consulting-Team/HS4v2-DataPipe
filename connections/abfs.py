import polars as pl
from adlfs import AzureBlobFileSystem
from config import Config
from logging import getLogger

logger = getLogger("jm_logger")


class ABFSConn:
    def __init__(self, config: Config):
        self.conn = AzureBlobFileSystem(
            account_name=config.abfs_acc_name, account_key=config.abfs_key
        )

        self.storage_options = {
            "account_name": config.abfs_acc_name,
            "account_key": config.abfs_key,
        }

        logger.debug("Successfully connected to Azure Blob.")

    def remove_dirs(self, path: str):
        abfs = self.conn

        if abfs.exists(path):
            abfs.rm(path, recursive=True)

            logger.debug(f"  - Existing temporary directory has been deleted.. '{path}'")

    def make_dirs(self, path: str):
        abfs = self.conn

        if not abfs.exists(path):
            abfs.makedirs(path, exist_ok=True)

            logger.debug(f"  - Temporary directory has been created. '{path}'.")

    def write_parquet(self, file_path: str, df: pl.DataFrame):
        try:
            df.write_parquet(file_path, storage_options=self.storage_options)

            logger.debug(f"  - The Dataframe has been copied to '{file_path}'.")
        except Exception as e:
            logger.error(f"❌ {e}")
            raise e
