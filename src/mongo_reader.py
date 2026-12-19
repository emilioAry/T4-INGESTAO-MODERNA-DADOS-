
import datetime
from itertools import islice

from bson import json_util
from bson.json_util import RELAXED_JSON_OPTIONS
from pymongo import MongoClient


class MongoReader:

    def __init__(self, database: str = "sample_mflix", dbutils=None):
        self.database = database
        self.dbutils = dbutils

        if self.dbutils is None:
            raise ValueError("dbutils must be provided.")

        self.uri = self.dbutils.secrets.get(
            scope="conn-db",
            key="cnn-mongodb-sampleflix"
        )

        self.client = MongoClient(
            self.uri,
            serverSelectionTimeoutMS=15_000,
            socketTimeoutMS=300_000,
            appName="databricks-mongodb-connector"
        )

    @staticmethod
    def _dbutils():
        import IPython
        return IPython.get_ipython().user_ns["dbutils"]

    def collections(self) -> list[str]:
        return sorted(
            self.client[self.database].list_collection_names()
        )

    def count(self, collection: str, filtro: dict | None = None) -> int:
        return self.client[self.database][collection].count_documents(
            filtro or {}
        )

    def extract_to_volume(
        self,
        collection: str,
        volume: str,
        ingestion_id: str,
        filtro: dict | None = None,
        projecao: dict | None = None,
        watermark_field: str | None = None,
        batch_size: int = 5_000
    ) -> dict:

        dbutils = self.dbutils

        landing_path = (
            f"{volume.rstrip('/')}/"
            f"{self.database}/{collection}/{ingestion_id}"
        )

        dbutils.fs.mkdirs(landing_path)

        cursor = self.client[self.database][collection].find(
            filter=filtro or {},
            projection=projecao,
            batch_size=batch_size
        )

        files = []
        records_read = 0
        watermark_final = None
        batch_number = 0

        try:
            while True:
                batch = list(islice(cursor, batch_size))

                if not batch:
                    break

                lines = []

                for document in batch:
                    lines.append(
                        json_util.dumps(
                            document,
                            json_options=RELAXED_JSON_OPTIONS
                        )
                    )

                    if watermark_field:
                        value = document.get(watermark_field)

                        if isinstance(value, datetime.datetime):
                            if value.tzinfo is None:
                                value = value.replace(
                                    tzinfo=datetime.timezone.utc
                                )
                            else:
                                value = value.astimezone(
                                    datetime.timezone.utc
                                )

                        if value is not None:
                            if watermark_final is None or value > watermark_final:
                                watermark_final = value

                batch_number += 1
                file_path = (
                    f"{landing_path}/batch-{batch_number:05d}.jsonl"
                )

                dbutils.fs.put(
                    file_path,
                    "\n".join(lines),
                    overwrite=False
                )

                files.append(file_path)
                records_read += len(batch)

        finally:
            cursor.close()

        return {
            "landing_path": landing_path,
            "files": files,
            "records_read": records_read,
            "watermark_final": (
                watermark_final.isoformat()
                if watermark_final else None
            )
        }

    def close(self):
        self.client.close()
