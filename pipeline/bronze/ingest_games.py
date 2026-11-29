"""bronze/games: kaggle game.csv + stats.nba.com LeagueGameLog -> Delta particionado por season, game_id único."""
import json
import time
from glob import glob
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from pipeline.bronze.ingestion_log import log_ingest
from pipeline.common.paths import data_root, table_path
from pipeline.common.schemas import GAMES
from pipeline.common.spark_session import get_spark


INT_COLS = [f.name for f in GAMES if f.dataType.simpleString() == "double" and "pct" not in f.name]


def gamelog_rows(path: str) -> list[tuple]:
    """LeagueGameLog (una fila por equipo) -> filas con el esquema GAMES (local/visitante por MATCHUP "vs."/"@")."""
    rs = json.loads(Path(path).read_text())["resultSets"][0]
    sides = {}
    for r in rs["rowSet"]:
        t = dict(zip((h.lower() for h in rs["headers"]), r))
        sides.setdefault(t["game_id"], {})["away" if " @ " in t["matchup"] else "home"] = t
    stype = "Playoffs" if path.endswith("_Playoffs.json") else "Regular Season"
    out = []
    for s in sides.values():
        if len(s) != 2:  # partido con un solo lado en el log: no se puede armar local/visitante
            continue
        flat = {**s["home"], "season_type": stype}
        for side in ("home", "away"):
            flat |= {f"{k}_{side}": v for k, v in s[side].items()}
        # double/long del esquema; el resto string (FAILFAST si algo no castea más abajo)
        out.append(tuple(None if (v := flat.get(f.name)) is None else float(v) if f.dataType.simpleString() == "double" else v
                         for f in GAMES) + (path,))
    return out


def ingest_games(spark, path: str, gamelog_dir: str = None) -> int:
    """Escribe bronze/games y devuelve cuántos duplicados de game_id eliminó."""
    df = spark.read.csv(path, header=True, schema=GAMES, mode="FAILFAST").withColumn("source_file", F.input_file_name())
    log_ingest(spark, "games", df)
    files = sorted(glob(f"{gamelog_dir}/*.json")) if gamelog_dir else []
    if files:
        gl = spark.createDataFrame([r for f in files for r in gamelog_rows(f)], StructType(GAMES.fields + [StructField("source_file", StringType())]))
        log_ingest(spark, "nba_gamelog", gl)
        df = df.unionByName(gl)
    # Conteos como "25.0" -> int (los *_pct se quedan double).
    df = df.select([F.col(c).cast("int") if c in INT_COLS else c for c in df.columns])
    y = F.substring("season_id", 2, 4).cast("int")  # 21996 -> 1996
    df = (
        df.withColumn("game_id", F.lpad("game_id", 10, "0"))
        .withColumn("game_date", F.to_date("game_date"))
        .withColumn("season", F.concat_ws("-", y, F.lpad((y + 1) % 100, 2, "0")))
    )
    # Duplicados (Kaggle y gamelog se traslapan en 1996-2023): gana la fila con menos nulos; el desempate final por
    # source_file es solo para que sea determinista (las fuentes coinciden en marcador salvo 1 partido).
    nulls = sum(F.col(c).isNull().cast("int") for c in df.columns)
    w = Window.partitionBy("game_id").orderBy(nulls, "season_id", "game_date", "team_id_home", "source_file")
    uniq = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn").cache()
    dups = df.count() - uniq.count()
    uniq.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("season").save(table_path("bronze", "games"))
    return dups


if __name__ == "__main__":
    t = time.time()
    raw = data_root() / "raw"
    print("duplicados eliminados:", ingest_games(get_spark("ingest_games"), f"{raw}/kaggle/csv/game.csv", f"{raw}/nba_gamelog"))
    print(f"ingest_games: {time.time() - t:.0f}s")
