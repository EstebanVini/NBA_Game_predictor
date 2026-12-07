"""bronze/pbp + bronze/shots -> silver/team_game: una fila por equipo por partido válido (PLAN §7.2).

Columnas `opp_*` = lo mismo del rival (lo que el equipo permite en defensa).
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from pipeline.common.paths import table_path
from pipeline.common.spark_session import get_spark
from pipeline.silver.pbp import events, on_game_teams

COUNTS = ["fga", "fgm", "fg3a", "fg3m", "fta", "ftm", "tov", "ast"]


def main() -> None:
    spark = get_spark("team_game")
    read = lambda layer, t: spark.read.format("delta").load(table_path(layer, t))
    games = read("silver", "games").where("is_valid")
    ev = on_game_teams(events(spark), games.select("game_id", "team_id_home", "team_id_away"))

    # Rebote ofensivo = lo toma el mismo equipo del último tiro fallado.
    w = Window.partitionBy("game_id").orderBy("eventnum").rowsBetween(Window.unboundedPreceding, -1)
    ev = ev.withColumn("miss_team", F.last(F.when(F.col("miss"), F.col("team_id")), ignorenulls=True).over(w))
    oreb = F.col("reb") & (F.col("team_id") == F.col("miss_team"))
    box = ev.where(F.col("team_id").isNotNull()).groupBy("game_id", "team_id").agg(
        *[F.sum(F.col(c).cast("int")).alias(c) for c in COUNTS], F.sum("pts").alias("pts"),
        F.sum(oreb.cast("int")).alias("oreb"), F.sum((F.col("reb") & ~oreb).cast("int")).alias("dreb"))
    periods = ev.groupBy("game_id").agg(F.max("period").alias("periods"))

    zone = F.col("shot_zone_basic")
    shots = read("bronze", "shots").groupBy("game_id", "team_id").agg(
        F.count("*").alias("shots"),
        F.sum((zone == "Restricted Area").cast("int")).alias("rim_fga"),
        F.sum(((zone == "Restricted Area") & (F.col("shot_made_flag") == 1)).cast("int")).alias("rim_fgm"),
        F.sum((zone == "Mid-Range").cast("int")).alias("mid_fga"),
        F.sum(zone.endswith("Corner 3").cast("int")).alias("corner3_fga"))

    t = box.join(periods, "game_id").join(shots, ["game_id", "team_id"], "left")
    t = t.withColumn("possessions", F.col("fga") - F.col("oreb") + F.col("tov") + 0.44 * F.col("fta"))
    raw = [c for c in t.columns if c not in ("game_id", "team_id", "periods")]
    opp = t.select("game_id", F.col("team_id").alias("opp_team_id"), *[F.col(c).alias(f"opp_{c}") for c in raw])
    t = t.join(opp, "game_id").where(F.col("team_id") != F.col("opp_team_id"))

    c = F.col
    metrics = {
        "pace": 48 * c("possessions") / (48 + 5 * (c("periods") - 4)),
        "off_rtg": 100 * c("pts") / c("possessions"),
        "def_rtg": 100 * c("opp_pts") / c("opp_possessions"),
        "fg3a_rate": c("fg3a") / c("fga"), "fg3_pct": c("fg3m") / c("fg3a"),
        "rim_fga_rate": c("rim_fga") / c("shots"), "rim_fg_pct": c("rim_fgm") / c("rim_fga"),
        "midrange_fga_rate": c("mid_fga") / c("shots"), "corner3_fga_rate": c("corner3_fga") / c("shots"),
        "ftr": c("fta") / c("fga"), "tov_rate": c("tov") / c("possessions"),
        "oreb_rate": c("oreb") / (c("oreb") + c("opp_dreb")), "dreb_rate": c("dreb") / (c("dreb") + c("opp_oreb")),
        "ast_rate": c("ast") / c("fgm"),
    }
    t = t.select("*", *[e.alias(k) for k, e in metrics.items()])
    # Mismas métricas del rival = lo que este equipo permite.
    opp_m = t.select("game_id", F.col("opp_team_id").alias("team_id"),
                     *[F.col(k).alias(f"opp_{k}") for k in metrics if k not in ("def_rtg",)])
    t = t.drop(*[f"opp_{k}" for k in raw if k != "pts"]).join(opp_m, ["game_id", "team_id"])

    g = games.select("game_id", "game_date", "season", "season_type", "team_id_home", "pts_home", "pts_away")
    t = (t.join(g, "game_id")
         .withColumn("is_home", F.col("team_id") == F.col("team_id_home"))
         .withColumn("won", F.col("pts") > F.col("opp_pts"))
         .drop("team_id_home", "pts_home", "pts_away"))
    t.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .partitionBy("season").save(table_path("silver", "team_game"))


if __name__ == "__main__":
    main()
