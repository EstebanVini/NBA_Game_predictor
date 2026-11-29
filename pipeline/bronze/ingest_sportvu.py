"""bronze/tracking: JSON Lines de SportVU -> una fila por (momento x entidad), Delta particionado por game_id."""
import sys
import time
from glob import glob
from pathlib import Path

from pyspark.sql import functions as F

from pipeline.bronze.ingestion_log import log_ingest
from pipeline.common.paths import data_root, table_path
from pipeline.common.spark_session import get_spark

# Los moments son arreglos heterogéneos: se leen como array<array<string>> y Spark conserva el texto crudo
# de cada elemento (el sexto, la lista de posiciones, queda como JSON en texto). visitor/home no se leen.
READ_SCHEMA = "gameid string, eventId string, moments array<array<string>>"
POSITION = "array<array<double>>"  # [team_id, player_id, x, y, z]


def ingest_sportvu(spark, pattern: str) -> None:
    pattern = f"{pattern}/*.jsonl" if Path(pattern).is_dir() else pattern
    files = sorted(glob(pattern))
    if not files:
        raise FileNotFoundError(f"sin archivos para {pattern}")
    m = F.explode("moments").alias("m")
    df = spark.read.schema(READ_SCHEMA).option("mode", "FAILFAST").json(files).select("gameid", "eventId", m)
    df = df.select(
        F.lpad("gameid", 10, "0").alias("game_id"),
        F.col("eventId").cast("int").alias("event_id"),
        F.col("m")[0].cast("int").alias("period"),
        F.col("m")[1].cast("long").alias("ts_ms"),
        F.col("m")[2].cast("double").alias("game_clock"),
        F.col("m")[3].cast("double").alias("shot_clock"),  # "null" crudo o null -> null
        F.explode(F.from_json(F.col("m")[5], POSITION)).alias("p"),
    ).select(
        "game_id", "event_id", "period", "ts_ms", "game_clock", "shot_clock",
        F.col("p")[0].cast("long").alias("team_id"),
        F.col("p")[1].cast("long").alias("player_id"),
        F.col("p")[2].alias("x"), F.col("p")[3].alias("y"), F.col("p")[4].alias("z"),
    )
    # Sobrescritura total: idempotente. Un archivo por partido, así que no hace falta shuffle.
    # ponytail: un solo job de ~2 mil millones de filas, si falla a medias se repite todo; pasar a replaceWhere por lotes si hace falta.
    path = table_path("bronze", "tracking")
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("game_id").save(path)

    # Log por archivo: se relee solo game_id de Delta y se une con la ruta del archivo (nombre = game_id.jsonl).
    paths = spark.createDataFrame([(Path(f).stem.zfill(10), str(Path(f).resolve())) for f in files], "game_id string, source_file string")
    log_ingest(spark, "sportvu", spark.read.format("delta").load(path).select("game_id").join(F.broadcast(paths), "game_id"))


if __name__ == "__main__":
    t = time.time()
    ingest_sportvu(get_spark("ingest_sportvu"), sys.argv[1] if len(sys.argv) > 1 else f"{data_root()}/raw/sportvu_jsonl")
    print(f"ingest_sportvu: {time.time() - t:.0f}s")
