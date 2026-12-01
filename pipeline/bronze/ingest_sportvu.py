"""JSONL de SportVU -> bronze/tracking: una fila por (momento × entidad), partición game_id.

Cada moment = [periodo, ts_ms, reloj_juego, reloj_tiro, null, posiciones]; posición = [team_id, player_id, x, y, z].
Los momentos se repiten entre eventos: se deduplican en silver (PLAN §4.1), aquí se conserva todo.
"""
from pyspark.sql import functions as F

from pipeline.bronze.ingestion_log import write_bronze
from pipeline.common.paths import uri
from pipeline.common.schemas import POSITIONS, TRACKING_JSON
from pipeline.common.spark_session import get_spark


def main() -> None:
    spark = get_spark("ingest_sportvu")
    events = spark.read.schema(TRACKING_JSON).json(uri("raw", "sportvu_jsonl", "*.jsonl"))
    moments = events.select(
        F.col("gameid").alias("game_id"), F.to_date("gamedate").alias("game_date"),
        F.col("eventId").cast("int").alias("event_id"), F.input_file_name().alias("source_file"),
        F.explode("moments").alias("m"))
    df = moments.select(
        "game_id", "game_date", "event_id", "source_file",
        F.col("m")[0].cast("int").alias("period"),
        F.col("m")[1].cast("bigint").alias("ts_ms"),
        F.col("m")[2].cast("double").alias("game_clock"),
        F.col("m")[3].cast("double").alias("shot_clock"),
        F.explode(F.from_json(F.col("m")[5], POSITIONS)).alias("p"),
    ).select(
        "game_id", "game_date", "event_id", "period", "ts_ms", "game_clock", "shot_clock",
        F.col("p")[0].cast("bigint").alias("team_id"), F.col("p")[1].cast("bigint").alias("player_id"),
        F.col("p")[2].alias("x"), F.col("p")[3].alias("y"), F.col("p")[4].alias("z"), "source_file",
    )
    write_bronze(df, "tracking", "game_id", "sportvu")


if __name__ == "__main__":
    main()
