"""Kaggle csv/game.csv -> bronze/games (partición season)."""
from pyspark.sql import functions as F

from pipeline.bronze.ingestion_log import write_bronze
from pipeline.common.paths import uri
from pipeline.common.schemas import GAMES, season_from_year, typed
from pipeline.common.spark_session import get_spark


def main() -> None:
    spark = get_spark("ingest_games")
    raw = spark.read.csv(uri("raw", "kaggle", "csv", "game.csv"), header=True, inferSchema=False)
    df = (typed(raw, GAMES)
          # season_id = <tipo><año>, p. ej. 22015 = temporada regular 2015-16
          .withColumn("season", season_from_year(F.substring("season_id", 2, 4)))
          .withColumn("game_date", F.to_date(F.substring("game_date", 1, 10)))
          .withColumn("source_file", F.input_file_name()))
    write_bronze(df, "games", "season", "kaggle_games")


if __name__ == "__main__":
    main()
