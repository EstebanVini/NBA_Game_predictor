"""bronze/pbp (+ shots, + Kaggle) -> silver/games y silver/data_quality_issues.

El partido se arma desde el play-by-play porque cubre 1996-2025; Kaggle no llega a las últimas temporadas y
se usa como segunda fuente para validar el marcador.
"""
from pyspark.sql import functions as F

from pipeline.common.paths import table_path
from pipeline.common.spark_session import get_spark
from pipeline.silver.pbp import events, on_game_teams


def main() -> None:
    spark = get_spark("games_clean")
    bronze = lambda t: spark.read.format("delta").load(table_path("bronze", t))
    ev = events(spark)

    # SCORE = "VISITANTE - LOCAL"; el marcador solo crece, así que el final es el máximo de cada lado.
    parts = F.split("score", " - ")
    score = ev.where(F.col("score").contains(" - ")).groupBy("game_id").agg(
        F.max(parts[0].cast("int")).alias("pts_away"), F.max(parts[1].cast("int")).alias("pts_home"))
    # Local = equipo que más aparece en la columna de descripción local (y viceversa).
    side = lambda flag, name: (ev.where(F.col(flag) & F.col("team_id").isNotNull())
                               .groupBy("game_id", "team_id").count()
                               .groupBy("game_id").agg(F.max_by("team_id", "count").alias(name)))
    meta = ev.groupBy("game_id").agg(F.first("season").alias("season"), F.first("season_type").alias("season_type"))
    teams = side("home_side", "team_id_home").join(side("away_side", "team_id_away"), "game_id")
    team_pts = on_game_teams(ev, teams).groupBy("game_id", "team_id").agg(F.sum("pts").alias("ev_pts"))
    date = bronze("shots").groupBy("game_id").agg(F.min(F.to_date("game_date", "yyyyMMdd")).alias("game_date"))
    kaggle = bronze("games").dropDuplicates(["game_id"]).select(
        "game_id", F.col("pts_home").alias("kaggle_pts_home"), F.col("pts_away").alias("kaggle_pts_away"))

    g = (meta.join(score, "game_id", "left").join(teams, "game_id", "left")
         .join(date, "game_id", "left").join(kaggle, "game_id", "left")
         .join(team_pts.select("game_id", F.col("team_id").alias("team_id_home"), F.col("ev_pts").alias("ev_pts_home")),
               ["game_id", "team_id_home"], "left")
         .join(team_pts.select("game_id", F.col("team_id").alias("team_id_away"), F.col("ev_pts").alias("ev_pts_away")),
               ["game_id", "team_id_away"], "left"))

    checks = {
        "sin_equipos": F.col("team_id_home").isNull() | F.col("team_id_away").isNull()
                       | (F.col("team_id_home") == F.col("team_id_away")),
        "sin_marcador": F.col("pts_home").isNull() | F.col("pts_away").isNull(),
        "sin_fecha": F.col("game_date").isNull(),
        "empate": F.col("pts_home") == F.col("pts_away"),
        # Los puntos sumados evento por evento deben dar el marcador: si no, faltan eventos y las métricas fallan.
        "marcador_vs_eventos": (F.coalesce("ev_pts_home", F.lit(-1)) != F.col("pts_home"))
                               | (F.coalesce("ev_pts_away", F.lit(-1)) != F.col("pts_away")),
        "marcador_vs_kaggle": F.col("kaggle_pts_home").isNotNull()
                              & ((F.col("kaggle_pts_home") != F.col("pts_home"))
                                 | (F.col("kaggle_pts_away") != F.col("pts_away"))),
    }
    issues = F.filter(F.array(*[F.when(F.coalesce(c, F.lit(False)), F.lit(k)) for k, c in checks.items()]),
                      lambda x: x.isNotNull())
    g = (g.withColumn("issues", issues)
         .withColumn("is_valid", F.size("issues") == 0)
         .withColumn("home_win", F.col("pts_home") > F.col("pts_away")))

    g.drop("issues").write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .partitionBy("season").save(table_path("silver", "games"))
    detail = F.format_string("pbp %s-%s · eventos %s-%s · kaggle %s-%s", "pts_home", "pts_away",
                             "ev_pts_home", "ev_pts_away", "kaggle_pts_home", "kaggle_pts_away")
    g.select("game_id", "season", F.explode("issues").alias("issue"), detail.alias("detail")) \
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(table_path("silver", "data_quality_issues"))


if __name__ == "__main__":
    main()
