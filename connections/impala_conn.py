from logging import getLogger
from time import perf_counter

import polars as pl
from impala.dbapi import connect
from impala.hiveserver2 import HiveServer2Connection

from config import Config

logger = getLogger("jm_logger")

TYPE_MAPPING_IMPALA = {
    "decimal": "float",
    "string": "string",
    "integer": "int",
    "boolean": "boolean",
    "timestamp": "timestamp",
}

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


class ImpalaConn:
    def __init__(self, config: Config):
        self.conn = _get_connection(config)

    def optimize_table(self, db_name: str, table_name: str, partition: str):
        """
        Optimize 명령 실행
        """
        conn = self.conn

        # three_days_ago = (datetime.now() - timedelta(days=1)).strftime(
        #     "%Y-%m-%d %H:%M:%S"
        # )
        # three_days_ago = (datetime.now(tz=timezone.utc) - timedelta(hours=1)).strftime(
        #     "%Y-%m-%d %H:%M:%S"
        # )
        # logger.debug(f"snapshot duration: {three_days_ago}")

        try:
            logger.info(f"👉 Optimize '{db_name}.{table_name}'")
            with conn.cursor() as cursor:
                # 메모리 설정
                cursor.execute("SET MEM_LIMIT=32g;")
                # 스레드 설정
                # cursor.execute("SET MT_DOP=0;")
                # SQL 컴파일 건너뛰기 (OOM 문제 발생 가능성 해소)
                cursor.execute("SET DISABLE_CODEGEN=true;")

                # Optimize Table
                start = perf_counter()
                sql = f"OPTIMIZE TABLE {db_name}.{table_name} (FILE_SIZE_THRESHOLD_MB=100);"
                cursor.execute(sql)
                logger.info(f"   - Optimize Table: {perf_counter() - start:.2f} sec")

                # 스냅샷 만료 (1시간 전 스냅샷까지만 보관)
                start = perf_counter()
                # sql = f"ALTER TABLE {db_name}.{table_name} EXECUTE expire_snapshots(CAST(now() - interval 1 days AS TIMESTAMP));"
                # sql = f"ALTER TABLE {db_name}.{table_name} EXECUTE expire_snapshots(CAST(now() - interval 1 hours AS TIMESTAMP));"
                # sql = f"ALTER TABLE {db_name}.{table_name} EXECUTE expire_snapshots('{three_days_ago}');"
                sql = f"ALTER TABLE {db_name}.{table_name} EXECUTE expire_snapshots(now());"
                cursor.execute(sql)
                logger.info(f"   - Expire Snapshots: {perf_counter() - start:.2f} sec")

                # 스냅샷 연결 끊긴 파일 삭제
                start = perf_counter()
                # sql = f"ALTER TABLE {db_name}.{table_name} EXECUTE remove_orphan_files(CAST(now() - interval 3 days AS TIMESTAMP));"
                # sql = f"ALTER TABLE {db_name}.{table_name} EXECUTE remove_orphan_files(CAST(now() - interval 1 hours AS TIMESTAMP));"
                sql = f"ALTER TABLE {db_name}.{table_name} EXECUTE remove_orphan_files(now());"
                cursor.execute(sql)
                logger.info(
                    f"   - Remove Orphan Files: {perf_counter() - start:.2f} sec"
                )

                # 통계 데이터 생성 --> 시간 오래 걸림
                # start = perf_counter()
                # cursor.execute(f"COMPUTE STATS {db_name}.{table_name};")
                # logger.info(f"   - Compute Stats: {perf_counter() - start:.2f} sec")

                # 테이블 리프레시
                start = perf_counter()
                sql = f"REFRESH {db_name}.{table_name}"
                cursor.execute(sql)
                logger.info(f"   - Refresh Table: {perf_counter() - start:.2f} sec")

        except Exception as e:
            logger.error(f"❌ [impalaConn.optimize_table]\n{e}")
            raise

    def merge_tables(self, param: dict[str, str]):
        """
        - source 테이블을 target 테이블에 병합
        """
        start = perf_counter()
        conn = self.conn
        # source_db_name: str = param["source_db_name"]
        source_table_name: str = param["source_table_name"]
        target_db_name: str = param["target_db_name"]
        target_table_name: str = param["target_table_name"]

        logger.info(
            f"👉 Merge 'tmp.{source_table_name}' to '{target_db_name}.{target_table_name}'"
        )

        try:
            with conn.cursor() as cursor:
                # cursor.execute("SET PARQUET_FALLBACK_SCHEMA_RESOLUTION=name")
                cursor.execute("SET MEM_LIMIT=64g")
                cursor.execute("SET DISABLE_CODEGEN=true")
                # cursor.execute("SET SORT_RUNS=false")

                # target 테이블과 source 테이블 열 순서 비교
                sql = f"DESCRIBE {target_db_name}.{target_table_name}"
                cursor.execute(sql)
                target_col_list = [
                    f"`{row[0]}`" if row[0].lower() in RESERVED_WORDS else row[0]
                    for row in cursor.fetchall()
                ]

                sql = f"DESCRIBE tmp.{source_table_name}"
                cursor.execute(sql)
                source_col_list = [
                    f"`{row[0]}`" if row[0].lower() in RESERVED_WORDS else row[0]
                    for row in cursor.fetchall()
                ]

                if len(target_col_list) != len(source_col_list):
                    msg = "The length of target columns and source columns is not same"
                    logger.error(msg)
                    raise ValueError(msg)

                for target_col, source_col in zip(target_col_list, source_col_list):
                    if target_col != source_col:
                        msg = f"The target column '{target_col}' is not same with source column of '{source_col}'."
                        logger.error(msg)
                        raise ValueError(msg)
                # --------------------------------------------------
                # source 테이블과 겹치는 행 삭제
                delete_sql = f"""
                    DELETE FROM {target_db_name}.{target_table_name}
                    WHERE ds_timestamp BETWEEN (SELECT MIN(ds_timestamp) FROM tmp.{source_table_name})
                    AND (SELECT MAX(ds_timestamp) FROM tmp.{source_table_name})
                """
                cursor.execute(delete_sql)

                # source 테이블 데이터 target 테이블에 삽입
                # insert_sql = f"""
                #     INSERT INTO {target_db_name}.{target_table_name} ({", \n\t".join(target_col_list)})
                #     SELECT {",\n\t".join(target_col_list)}
                #     FROM tmp.{source_table_name}
                # """
                # insert_sql = f"""
                #     INSERT INTO {target_db_name}.{target_table_name} /* +CLUSTERED */
                #     SELECT {",\n\t".join(target_col_list)}
                #     FROM tmp.{source_table_name}
                # """
                insert_sql = f"""
                    INSERT INTO {target_db_name}.{target_table_name} /* +SHUFFLE */
                    SELECT {",\n\t".join(target_col_list)}
                    FROM tmp.{source_table_name}
                """
                cursor.execute(insert_sql)

                cursor.execute(sql)
                logger.info(f"   - Elapsed: {perf_counter() - start:.2f} sed")

        except Exception as e:
            logger.error(f"❌ {e}")
            raise

    def create_temporary_table(self, table_name: str, location: str, df: pl.DataFrame):
        """
        - 스테이징 작업을 위한 임시 테이블 생성
        - Iceberg 테이블에 parquet를 바로 연결할 수 없음
        - 레거시 테이블은 parquet 파일만 있으면 테이블 조회가 가능
        - 레거시 테이블을 만들고 이를 아이스버그 테이블에 병합해야 함
        """
        logger.info("👉 Create a temporary table.")
        conn = self.conn

        col_str = []
        for k, v in df.schema.items():
            # 컬럼 이름이 예약어에 포함돼있을 경우
            if k in RESERVED_WORDS:
                k = f"`{k}`"

            match v:
                case pl.Float32:
                    col_str.append(f"{k}    float")
                case pl.Int32:
                    col_str.append(f"{k}    int")
                case pl.Boolean:
                    col_str.append(f"{k}    boolean")
                case pl.Datetime:
                    col_str.append(f"{k}    timestamp")
                case pl.String:
                    col_str.append(f"{k}    string")
                case _:
                    logger.warning(f"Not available data type.: {v}")
                    continue
        col_str = ",\n".join(col_str)

        sql = f"""
            CREATE EXTERNAL TABLE tmp.{table_name} (
                {col_str}
            )
            STORED AS PARQUET
            LOCATION '{location}'
        """
        logger.debug(f"Create External Table: {location}")
        try:
            with conn.cursor() as cursor:
                cursor.execute(sql)

            logger.info(f"   - '{table_name}' has been created.")
        except Exception as e:
            logger.error(f"❌ {e}")
            raise

    def drop_table(self, table_name: str, db_name: str = "tmp"):
        """
        db_name에서 table_name 삭제
        """
        conn = self.conn
        sql = f"DROP TABLE IF EXISTS {db_name}.{table_name} PURGE"

        try:
            with conn.cursor() as cursor:
                cursor.execute(sql)
                # logger.debug(
                #     f"  - The table '{db_name}.{table_name}' has been dropped."
                # )

        except Exception as e:
            logger.error(f"❌ [impalaConn.drop_table]\n{e}")
            raise

    def table_exists(self, db_name: str, table_name: str) -> bool:
        """
        db_name에 table_name이 존재하는지 확인
        """

        tables = self.show_tables(db_name)

        if tables.is_empty():
            # 데이터프레임이 비어있을 경우 (데이터베이스에 테이블이 하나도 없을 경우)
            return False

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
            with conn.cursor() as cursor:
                cursor.execute(sql)

                rows = cursor.fetchall()
                schema = [desc[0] for desc in cursor.description or []]

                df = pl.DataFrame(rows, schema=schema, orient="row")
            return df
        except Exception as e:
            logger.error(f"❌ [impala_conn.show_tables]\n{e}")
            raise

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
                -- 'write.sort.order' = 'ds_timestamp',
                -- 'write.target-file-size-bytes' = '1073741824',
                'write.target-file-size-bytes' = '134217728',
                'write.update.mode' = 'copy-on-write',
                'write.delete.mode' = 'copy-on-write',
                -- 'write.update.mode' = 'merge-on-read',
                -- 'write.delete.mode' = 'merge-on-read',
                -- 'write.merge.mode' = 'merge-on-read',
                'history.expire.max-snapshot-age-ms'='86400000',  -- 24시간 이상 된 스냅샷 만료
                'history.expire.min-snapshots-to-keep'='1',       -- 최소 1개의 최신 스냅샷은 유지

                'write.metadata.metrics.default' = 'none',
                'write.metadata.metrics.column.ds_timestamp' = 'full',
                'write.metadata.delete-after-commit.enabled' = 'true',
                'write.metadata.previous-versions-max' = '5'
            )
        """

        try:
            with self.conn.cursor() as cursor:
                cursor.execute(sql)
        except Exception as e:
            logger.error(f"[ImpalaConn.create_table]\n{e}")
            raise


def _get_connection(config: Config) -> HiveServer2Connection:
    try:
        conn = connect(
            host=config.impala_host or "",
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
        raise
