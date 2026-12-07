"""Reporte de calidad de bronze (criterios de Fase 1). Uso: make gcp-submit JOB=pipeline.common.quality"""
from pyspark.sql import functions as F

from pipeline.common.paths import table_path, uri
from pipeline.common.spark_session import get_spark


def main() -> dict:
    spark = get_spark("quality_bronze")
    read = lambda t: spark.read.format("delta").load(table_path("bronze", t))
    out = {t: read(t).count() for t in ("games", "pbp", "shots", "tracking")}

    games = read("games")
    out["games_distinct_game_id"] = games.select("game_id").distinct().count()
    dups = games.groupBy("game_id").count().where("count > 1")
    out["games_duplicated_game_id"] = dups.count()
    if out["games_duplicated_game_id"]:
        dups.join(games, "game_id").select("game_id", "season", "season_type", "game_date", "team_id_home",
                                           "team_id_away", "pts_home", "pts_away").orderBy("game_id").show(10)

    # JSONL que no aportaron filas a tracking (p. ej. partido sin momentos).
    conf = spark._jsc.hadoopConfiguration()
    pattern = spark._jvm.org.apache.hadoop.fs.Path(uri("raw", "sportvu_jsonl", "*.jsonl"))
    # Se compara por nombre: globStatus e input_file_name() escriben distinto el prefijo (file:/ vs file:///).
    files = {s.getPath().getName(): s.getLen() for s in pattern.getFileSystem(conf).globStatus(pattern)}
    used = {r.source_file.rsplit("/", 1)[-1] for r in read("tracking").select("source_file").distinct().collect()}
    out["tracking_games"] = read("tracking").select("game_id").distinct().count()
    out["sportvu_files_without_rows"] = {f: files[f] for f in files if f not in used}

    for k, v in out.items():
        print(f"QUALITY {k}: {v}")
    return out


if __name__ == "__main__":
    main()
