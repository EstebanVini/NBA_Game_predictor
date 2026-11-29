"""1.6: una fila por archivo ingerido en bronze/ingestion_log (append)."""
import os

from pyspark.sql import functions as F

from pipeline.common.paths import table_path


def log_ingest(spark, source: str, df) -> None:
    """df debe traer la columna `source_file` (ruta o URI file:); una fila por archivo."""
    rows = df.groupBy("source_file").count().collect()
    log = [(source, r["source_file"], r["count"], os.path.getsize(r["source_file"].removeprefix("file:"))) for r in rows]
    (
        spark.createDataFrame(log, "source string, file string, rows long, bytes long")
        .withColumn("ingested_at", F.current_timestamp())
        .write.format("delta").mode("append").save(table_path("bronze", "ingestion_log"))
    )
