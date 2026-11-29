"""bronze/pbp (y helper compartido con shots): CSV nba_data -> Delta particionado por season."""
import time

from pyspark.sql import functions as F

from pipeline.bronze.ingestion_log import log_ingest
from pipeline.common.paths import data_root, table_path
from pipeline.common.schemas import PBP
from pipeline.common.spark_session import get_spark


def ingest_nba_data(spark, prefix: str, schema, table: str) -> None:
    """Lee nbastats_*/shotdetail_* (regular y _po) en una sola lectura."""
    df = spark.read.csv(f"{data_root()}/raw/nba_data/{prefix}_*.csv", header=True, schema=schema, mode="FAILFAST")
    df = df.toDF(*[c.lower() for c in df.columns]).withColumn("source_file", F.input_file_name())
    year = F.regexp_extract("source_file", rf"{prefix}_(?:po_)?(\d{{4}})\.csv$", 1).cast("int")
    df = (
        df.withColumn("game_id", F.lpad("game_id", 10, "0"))
        .withColumn("season", F.concat_ws("-", year, F.lpad((year + 1) % 100, 2, "0")))
        .withColumn("season_type", F.when(F.col("source_file").contains(f"{prefix}_po_"), "Playoffs").otherwise("Regular Season"))
    )
    if "game_date" in df.columns:
        df = df.withColumn("game_date", F.to_date("game_date", "yyyyMMdd"))
    # Una sola pasada: los archivos son por temporada, así que repartimos por season antes de escribir.
    df.repartition("season").write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("season").save(table_path("bronze", table))
    log_ingest(spark, table, spark.read.format("delta").load(table_path("bronze", table)))


if __name__ == "__main__":
    t = time.time()
    ingest_nba_data(get_spark("ingest_pbp"), "nbastats", PBP, "pbp")
    print(f"ingest_pbp: {time.time() - t:.0f}s")
