"""
OPTIMIZE 명령어 실행
"""

import argparse
import os
from datetime import datetime, timedelta, timezone
from time import perf_counter
from typing import Any

from dotenv import load_dotenv
from impala.dbapi import connect

# from connections import impala_conn
from jm_logger import get_logger


class Config:
    def __init__(self, db_name: str, table_name: str):
        self.db_name = db_name
        self.table_name = table_name
        self._set_impala_conn()

    def display(self):
        logger.debug(f"db_name: {self.db_name}")
        logger.debug(f"table_name: {self.table_name}")

    def _set_impala_conn(self):
        impala_host = os.getenv("IMPALA_HOST")
        impala_port = int(os.getenv("IMPALA_PORT") or "0")
        impala_user = os.getenv("IMPALA_USER")
        impala_pwd = os.getenv("IMPALA_PWD")

        try:
            conn = connect(
                host=impala_host or "",
                port=impala_port,
                user=impala_user,
                password=impala_pwd,
                database="default",
                auth_mechanism="LDAP",
                use_ssl=True,
                use_http_transport=True,
                http_path="cliservice",
            )

            self.impala_conn = conn
        except Exception as e:
            logger.error(e)
            raise

        self.imapal_host = impala_host


logger: Any = None
config: Config | None = None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Optimized table.")
    parser.add_argument("--db", type=str, required=True, help="Database name")
    parser.add_argument("--table", type=str, required=True, help="Table name")
    args = parser.parse_args()

    return args


def initialize():
    global logger, config
    sep = "-" * 80

    load_dotenv()

    # 로거 초기화
    logger = get_logger("logs/etc/optimize_table.log")
    logger.info(f"{sep}")
    args = parse_args()
    config = Config(db_name=args.db, table_name=args.table)


def optimize_table():
    logger.info("Optimize Table")

    if config:
        config.display()

        with config.impala_conn as conn:
            try:
                cursor = conn.cursor()
                cursor.execute("SET MEM_LIMIT=24g;")
                cursor.execute("SET DISABLE_CODEGEN=true;")

                duration_expire = (
                    datetime.now(tz=timezone.utc) - timedelta(hours=1)
                ).strftime("%Y-%m-%d %H:%M:%S")

                duration_orphan = (
                    datetime.now(tz=timezone.utc) - timedelta(days=1)
                ).strftime("%Y-%m-%d %H:%M:%S")

                # Optimize Table
                start = perf_counter()
                sql = f"""
                    OPTIMIZE TABLE {config.db_name}.{config.table_name}
                    (FILE_SIZE_THRESHOLD_MB=100);
                """
                cursor.execute(sql)
                logger.info(f"   - Optimize Table: {perf_counter() - start:.2f} sec")

                # 스냅샷 만료 (1시간 전 스냅샷까지만 보관)
                start = perf_counter()
                # sql = f"""
                #     ALTER TABLE {config.db_name}.{config.table_name}
                #     EXECUTE expire_snapshots(now());
                # """
                sql = f"""
                    ALTER TABLE {config.db_name}.{config.table_name}
                    EXECUTE expire_snapshots('{duration_expire}');
                """
                cursor.execute(sql)
                logger.info(f"   - Expire Snapshots: {perf_counter() - start:.2f} sec")

                # 스냅샷 연결 끊긴 파일 삭제
                start = perf_counter()
                # sql = f"""
                #     ALTER TABLE {config.db_name}.{config.table_name}
                #     EXECUTE remove_orphan_files(now());
                # """
                sql = f"""
                    ALTER TABLE {config.db_name}.{config.table_name}
                    EXECUTE remove_orphan_files('{duration_orphan}');
                """
                cursor.execute(sql)
                logger.info(
                    f"   - Remove Orphan Files: {perf_counter() - start:.2f} sec"
                )
                logger.info(
                    f"   - Remove Orphan Files: {perf_counter() - start:.2f} sec"
                )

                # 테이블 리프레시
                start = perf_counter()
                sql = f"REFRESH {config.db_name}.{config.table_name}"
                cursor.execute(sql)
                logger.info(f"   - Refresh Table: {perf_counter() - start:.2f} sec")
            except Exception as e:
                logger.error(e)
                raise
    else:
        msg = "The 'config' variable is None."
        logger.error(msg)
        raise ValueError(msg)


if __name__ == "__main__":
    initialize()
    optimize_table()
