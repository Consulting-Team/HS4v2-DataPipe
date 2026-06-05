import polars as pl
from config import Config
from impala.dbapi import connect
from impala.hiveserver2 import HiveServer2Connection
from logging import getLogger

logger = getLogger("jm_logger")


class ImpalaConn:
    def __init__(self, config: Config):
        self.conn = _get_connection(config)


    def table_exists(self, db_name: str, table_name: str) -> bool:
        """
        db_name에 tbl_name이 존재하는지 확인
        """

        tables = self.show_tables(db_name)
        result = tables.select(pl.col("name").str.contains(table_name).any()).item()

        return result

    def show_tables(self, db_name: str) -> pl.DataFrame:
        """
        db_name에 존재하는 테이블 이름 데이터프레임으로 반환
        """
        conn = self.conn
        sql = f"SHOW TABLES IN {db_name};"

        try:
            cursor = conn.cursor()
            cursor.execute(sql)

            rows = cursor.fetchall()
            schema = [desc[0] for desc in cursor.description]

            df = pl.DataFrame(rows, schema=schema, orient="row")

            cursor.close()

            return df
        except Exception as e:
            logger.error(f"❌ [impala_conn.show_tables]\n{e}")
            raise e


def _get_connection(config: Config) -> HiveServer2Connection:
    try:
        conn = connect(
            host=config.impala_host,
            port=config.impala_port,
            user=config.impala_user,
            password=config.impala_pwd,
            database="default",
            auth_mechanism="LDAP",
            use_ssl=True,
            use_http_transport=True,
            http_path="cliservice",
        )

        logger.debug("Successfully connected to Impala.")

        return conn
    except Exception as e:
        logger.error(f"❌ [impala_conn._get_connection]\n{e}")
        raise e
