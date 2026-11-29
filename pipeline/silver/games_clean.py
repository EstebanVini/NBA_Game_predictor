"""silver/games (+ silver/data_quality_issues): temporadas del plan, solo regular y playoffs, marcador validado contra pbp."""
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from pipeline.common.paths import SETTINGS, table_path
from pipeline.common.quality import check
from pipeline.common.spark_session import get_spark

SEASON_TYPES = ["Regular Season", "Playoffs"]


def clock_s(c: str = "pctimestring"):
    """Reloj del pbp "M:SS" -> segundos restantes del periodo."""
    m = F.split(c, ":")
    return m[0].cast("int") * 60 + m[1].cast("double")


def pbp_final_scores(pbp):
    """Último `score` no nulo por partido. Formato de stats.nba.com: "visitante - local"."""
    w = Window.partitionBy("game_id").orderBy(F.desc("period"), clock_s(), F.desc("eventnum"))
    s = F.split("score", " - ")
    return (
        pbp.filter("score is not null").withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
        .select("game_id", s[0].cast("int").alias("pbp_pts_away"), s[1].cast("int").alias("pbp_pts_home"))
    )


def games_clean(spark) -> dict:
    lo, hi = SETTINGS["seasons"]["first"], SETTINGS["seasons"]["last"]
    in_plan = F.col("season").between(lo, hi) & F.col("season_type").isin(SEASON_TYPES)
    g = spark.read.format("delta").load(table_path("bronze", "games")).filter(in_plan)
    check(g, "bronze/games (plan)", unique=["game_id"], not_null=["game_id", "game_date", "team_id_home", "team_id_away"])
    pbp = spark.read.format("delta").load(table_path("bronze", "pbp")).filter(in_plan)
    fin = pbp_final_scores(pbp)

    score = lambda a, h: F.concat_ws("-", F.coalesce(a.cast("string"), F.lit("null")), F.coalesce(h.cast("string"), F.lit("null")))
    j = g.join(fin, "game_id", "left")
    issue = (
        F.when(F.col("pbp_pts_home").isNull(), "no_pbp")
        .when(F.col("pts_home").isNull() | F.col("pts_away").isNull(), "null_score")
        .when((F.col("pts_home") != F.col("pbp_pts_home")) | (F.col("pts_away") != F.col("pbp_pts_away")), "score_mismatch")
        .when(F.col("pts_home") == F.col("pts_away"), "tie")
        .when(F.col("wl_home").isNotNull() & ((F.col("wl_home") == "W") != (F.col("pts_home") > F.col("pts_away"))), "wl_mismatch")
    )
    detail = F.concat(F.lit("games "), score(F.col("pts_away"), F.col("pts_home")), F.lit(" pbp "), score(F.col("pbp_pts_away"), F.col("pbp_pts_home")))
    j = j.withColumn("issue", issue).withColumn("detail", detail).cache()

    issues = j.filter("issue is not null").select("game_id", "issue", "detail").unionByName(
        fin.join(g.select("game_id"), "game_id", "left_anti").select(
            "game_id", F.lit("not_in_games").alias("issue"), F.concat(F.lit("pbp "), score(F.col("pbp_pts_away"), F.col("pbp_pts_home"))).alias("detail"))
    )
    out = (
        j.withColumn("is_valid", F.col("issue").isNull())
        .withColumn("home_win", F.col("pts_home") > F.col("pts_away"))
        .drop("issue", "detail", "pbp_pts_home", "pbp_pts_away")
    )
    n = check(out, "silver/games", unique=["game_id"], rows=g.count())
    out.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("season").save(table_path("silver", "games"))
    issues.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(table_path("silver", "data_quality_issues"))
    counts = {r["issue"]: r["count"] for r in issues.groupBy("issue").count().collect()}
    counts["games"], counts["invalid"] = n, out.filter("not is_valid").count()
    return counts


if __name__ == "__main__":
    t = time.time()
    c = games_clean(get_spark("games_clean"))
    print(c, f"inválidos {100 * c['invalid'] / c['games']:.2f}%", f"games_clean: {time.time() - t:.0f}s")
