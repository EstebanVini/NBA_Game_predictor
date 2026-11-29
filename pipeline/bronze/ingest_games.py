"""bronze/games: kaggle game.csv -> Delta particionado por season, game_id único."""
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from pipeline.bronze.ingestion_log import log_ingest
from pipeline.common.paths import data_root, table_path
from pipeline.common.schemas import GAMES
from pipeline.common.spark_session import get_spark


INT_COLS = [f.name for f in GAMES if f.name not in ("season_id",) and f.dataType.simpleString() == "double" and "pct" not in f.name]


def ingest_games(spark, path: str) -> int:
    """Escribe bronze/games y devuelve cuántos duplicados de game_id eliminó."""
    df = spark.read.csv(path, header=True, schema=GAMES, mode="FAILFAST").withColumn("source_file", F.input_file_name())
    log_ingest(spark, "games", df)
    # Conteos como "25.0" -> int (los *_pct se quedan double).
    df = df.select([F.col(c).cast("int") if c in INT_COLS else c for c in df.columns])
    y = F.substring("season_id", 2, 4).cast("int")  # 21996 -> 1996
    df = (
        df.withColumn("game_id", F.lpad("game_id", 10, "0"))
        .withColumn("game_date", F.to_date("game_date"))
        .withColumn("season", F.concat_ws("-", y, F.lpad((y + 1) % 100, 2, "0")))
    )
    # Duplicados: nos quedamos con la fila con más datos (menos nulos) y, a igualdad, la de season_id/game_date menor.
    nulls = sum(F.col(c).isNull().cast("int") for c in df.columns)
    w = Window.partitionBy("game_id").orderBy(nulls, "season_id", "game_date", "team_id_home")
    uniq = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn").cache()
    dups = df.count() - uniq.count()
    uniq.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("season").save(table_path("bronze", "games"))
    return dups


if __name__ == "__main__":
    t = time.time()
    print("duplicados eliminados:", ingest_games(get_spark("ingest_games"), f"{data_root()}/raw/kaggle/csv/game.csv"))
    print(f"ingest_games: {time.time() - t:.0f}s")
