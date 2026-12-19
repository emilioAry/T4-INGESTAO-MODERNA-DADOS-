import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType,
    DoubleType
)


class MongoIngestion:

    def __init__(self, reader, spark, config):
        self.reader = reader
        self.spark = spark
        self.config = config

        self.catalog = config["destination"]["catalog"]
        self.schema = config["destination"]["schema"]
        self.landing_volume = config["landing"]["volume"]

        self.spark.sql(
            f"CREATE SCHEMA IF NOT EXISTS {self.catalog}.{self.schema}"
        )

        self.control_table = (
            f"{self.catalog}.{self.schema}.control_ingestion_log"
        )

        self._create_control_table()

    def _create_control_table(self):
        self.spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {self.control_table} (
                _ingestion_id STRING,
                collection_name STRING,
                load_type STRING,
                watermark_initial STRING,
                watermark_final STRING,
                records_read LONG,
                records_written LONG,
                start_time TIMESTAMP,
                end_time TIMESTAMP,
                duration_seconds DOUBLE,
                status STRING,
                error_message STRING
            )
            USING DELTA
        """)

    def _get_watermark(self, collection_name):
        result = self.spark.sql(f"""
            SELECT MAX(watermark_final) AS watermark
            FROM {self.control_table}
            WHERE collection_name = '{collection_name}'
              AND status = 'SUCCESS'
              AND watermark_final IS NOT NULL
        """).first()

        return result["watermark"]

    def ingest_collection(self, collection_name):

        collection_config = self.config["collections"][collection_name]

        load_type = collection_config["mode"]
        watermark_field = collection_config.get("watermark_field")

        ingestion_id = str(uuid.uuid4())
        start_time = datetime.now(timezone.utc)

        records_read = 0
        records_written = 0
        watermark_initial = None
        watermark_final = None
        status = "SUCCESS"
        error_message = None

        target_table = (
            f"{self.catalog}.{self.schema}.{collection_name}"
        )

        try:
            filtro = {}

            if load_type == "incremental":
                if not watermark_field:
                    raise ValueError(
                        f"Watermark não configurada para {collection_name}"
                    )

                watermark_initial = self._get_watermark(collection_name)

                if watermark_initial:
                    watermark_datetime = datetime.fromisoformat(
                        watermark_initial.replace("Z", "+00:00")
                    )

                    filtro = {
                        watermark_field: {"$gt": watermark_datetime}
                    }

            extraction = self.reader.extract_to_volume(
                collection=collection_name,
                volume=self.landing_volume,
                ingestion_id=ingestion_id,
                filtro=filtro,
                watermark_field=watermark_field
            )

            records_read = extraction["records_read"]
            watermark_final = extraction["watermark_final"] or watermark_initial

            if records_read > 0:
                landing_path = extraction["landing_path"]

                raw_df = (
                    self.spark.read
                    .text(landing_path)
                    .select(
                        F.col("value").alias("_source_document"),
                        F.col("_metadata.file_path").alias("_source_path")
                    )
                )

                df = raw_df.select(
                    F.coalesce(
                        F.get_json_object(
                            "_source_document", "$._id.$oid"
                        ),
                        F.get_json_object(
                            "_source_document", "$._id"
                        )
                    ).alias("_source_id"),
                    "_source_document",
                    "_source_path"
                )

                if df.filter(
                    F.col("_source_id").isNull()
                ).limit(1).count() > 0:
                    raise ValueError(
                        f"Registro sem _source_id em {collection_name}"
                    )

                if df.groupBy("_source_id").count().filter(
                    F.col("count") > 1
                ).limit(1).count() > 0:
                    raise ValueError(
                        f"_source_id duplicado no lote de {collection_name}"
                    )

                if self.spark.catalog.tableExists(target_table):
                    existing_ids = (
                        self.spark.table(target_table)
                        .select("_source_id")
                        .dropDuplicates()
                    )

                    df = df.join(
                        existing_ids,
                        on="_source_id",
                        how="left_anti"
                    )

                df = (
                    df
                    .withColumn("_ingestion_id", F.lit(ingestion_id))
                    .withColumn(
                        "_ingestion_timestamp",
                        F.current_timestamp()
                    )
                    .withColumn("_load_type", F.lit(load_type))
                    .withColumn("_ingestion_date", F.current_date())
                )

                records_written = df.count()

                if records_written > 0:
                    (
                        df.write
                        .format("delta")
                        .mode("append")
                        .saveAsTable(target_table)
                    )

        except Exception as exc:
            status = "FAILED" if records_written == 0 else "PARTIAL"
            error_message = str(exc)

        end_time = datetime.now(timezone.utc)

        log = [(
            ingestion_id,
            collection_name,
            load_type,
            watermark_initial,
            watermark_final,
            records_read,
            records_written,
            start_time,
            end_time,
            (end_time - start_time).total_seconds(),
            status,
            error_message
        )]

        schema = StructType([
            StructField("_ingestion_id", StringType(), False),
            StructField("collection_name", StringType(), False),
            StructField("load_type", StringType(), False),
            StructField("watermark_initial", StringType(), True),
            StructField("watermark_final", StringType(), True),
            StructField("records_read", LongType(), False),
            StructField("records_written", LongType(), False),
            StructField("start_time", TimestampType(), False),
            StructField("end_time", TimestampType(), False),
            StructField("duration_seconds", DoubleType(), False),
            StructField("status", StringType(), False),
            StructField("error_message", StringType(), True)
        ])

        log_df = self.spark.createDataFrame(
            log,
            schema=schema
        )

        (
            log_df.write
            .format("delta")
            .mode("append")
            .saveAsTable(self.control_table)
        )

        if status != "SUCCESS":
            raise RuntimeError(
                f"Ingestão de {collection_name}: "
                f"{status}. {error_message}"
            )

        return {
            "collection": collection_name,
            "records_read": records_read,
            "records_written": records_written,
            "watermark": watermark_final,
            "status": status
        }
