"""Reportes de calidad por capa. Uso: make gcp-submit JOB=pipeline.common.quality ARGS=bronze|silver"""
import sys

from pyspark.sql import functions as F

from pipeline.common.paths import table_path, uri
from pipeline.common.spark_session import get_spark


def bronze() -> dict:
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

    return report(out)


def silver() -> dict:
    spark = get_spark("quality_silver")
    read = lambda t: spark.read.format("delta").load(table_path("silver", t))
    games, tg = read("games"), read("team_game")
    valid = games.where("is_valid").count()
    out = {"games": games.count(), "games_valid": valid,
           "games_duplicated_game_id": games.count() - games.select("game_id").distinct().count()}
    out["invalid_pct"] = round(100 * (1 - valid / out["games"]), 2)
    out["issues"] = {r.issue: r["count"] for r in read("data_quality_issues").groupBy("issue").count().collect()}
    out["invalid_by_season"] = {r.season: r["count"] for r in games.where("not is_valid").groupBy("season").count()
                                .orderBy("season").collect()}
    out["team_game"] = tg.count()
    out["team_game_games_without_2_rows"] = tg.groupBy("game_id").count().where("count != 2").count()
    out["team_game_vs_valid"] = out["team_game"] - 2 * valid  # criterio: 0
    out["team_game_null_off_rtg"] = tg.where(F.col("off_rtg").isNull()).count()
    out["tracking_team_game"] = read("tracking_team_game").count()
    return report(out)


def report(out: dict) -> dict:
    for k, v in out.items():
        print(f"QUALITY {k}: {v}")
    return out


if __name__ == "__main__":
    {"bronze": bronze, "silver": silver}[sys.argv[1] if len(sys.argv) > 1 else "bronze"]()
