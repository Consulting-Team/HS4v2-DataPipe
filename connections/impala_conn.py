import polars as pl
from config import Config
from impala.dbapi import connect
from impala.hiveserver2 import HiveServer2Connection
from logging import getLogger

logger = getLogger("jm_logger")

TYPE_MAPPING_IMPALA = {
    "decimal": "float",
    "string": "string",
    "integer": "int",
    "boolean": "boolean",
    "timestamp": "timestamp",
}


class ImpalaConn:
    def __init__(self, config: Config):
        self.conn = _get_connection(config)

    def table_exists(self, db_name: str, table_name: str) -> bool:
        """
        db_name에 tbl_name이 존재하는지 확인
        """

        tables = self.show_tables(db_name)
        result = tables.select(
            pl.col("name").str.contains(table_name.lower()).any()
        ).item()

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

    def create_table(
        self, db_name: str, table_name: str, location: str, dp_map: pl.DataFrame
    ):
        """
        Iceberg 테이블 생성
        """
        logger.warning(
            f"⚠️  Create a new table since {db_name}.{table_name} does not exist."
        )

        dp_map = dp_map.with_columns(
            pl.col("Type").str.to_lowercase().replace(TYPE_MAPPING_IMPALA, default=None)
        )

        # 예약어
        RESERVED_WORDS = [
            "condition",
            "primary",
            "foreign",
            "type",
            "user",
            "group",
            "order",
            "select",
        ]

        cols_str = (
            dp_map.select(
                pl.concat_str(
                    [
                        pl.when(
                            pl.col("ImpalaTag").str.to_lowercase().is_in(RESERVED_WORDS)
                        )
                        .then(
                            pl.concat_str(
                                [pl.lit("`"), pl.col("ImpalaTag"), pl.lit("`")]
                            )
                        )
                        .otherwise(pl.col("ImpalaTag")),
                        pl.col("Type"),
                    ],
                    separator="    ",
                ).str.join(delimiter=",\n")
            )
        ).item()

        cols_str = "ds_timestamp    timestamp,\n" + cols_str

        sql = f"""
            CREATE TABLE IF NOT EXISTS {db_name}.{table_name} (
                {cols_str}
            ) 
            PARTITIONED BY SPEC(YEARS(ds_timestamp))
            STORED AS ICEBERG
            LOCATION '{location}'
            TBLPROPERTIES (
                'format-version' = '2',
                'write.format.default' = 'parquet',
                'write.parquet.compression-codec' = 'snappy',
                'write.sort.order' = 'ds_timestamp',
                'write.target-file-size-bytes' = '536870912',
                'history.expire.max-snapshot-age-ms'='86400000', -- 24시간 이상 된 스냅샷 만료
                'history.expire.min-snapshots-to-keep'='1'       -- 최소 1개의 최신 스냅샷은 유지
            )
        """

        try:
            cursor = self.conn.cursor()
            cursor.execute(sql)
        except Exception as e:
            logger.error(e)
        finally: 
            if cursor:
                cursor.close()

        return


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
