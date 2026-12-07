"""silver -> gold/team_features, gold/matchups y gold/latest_team_features (PLAN §7.3, Fase 4).

Regla §3.1: toda variable de un partido sale SOLO de partidos anteriores (`rowsBetween(-N, -1)`; Elo antes del
partido). `latest_team_features` incluye el último partido: es el estado del equipo "hoy", para la API.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from pipeline.common.paths import SETTINGS, table_path
from pipeline.common.spark_session import get_spark

METRICS = ["won", "off_rtg", "def_rtg", "pace", "fg3a_rate", "rim_fga_rate", "midrange_fga_rate", "ftr", "tov_rate",
           "oreb_rate", "dreb_rate", "ast_rate", "opp_fg3a_rate", "opp_fg3_pct", "opp_rim_fg_pct", "opp_tov_rate"]
WINDOWS = SETTINGS["windows"]
ELO_START, ELO_K, ELO_HOME, ELO_CARRY = 1500.0, 20.0, 100.0, 0.75  # parámetros de Elo de FiveThirtyEight
MAX_REST = 10


def elo(games: list) -> tuple[dict, dict]:
    """Elo partido a partido (secuencial, en el driver: ~37 mil partidos).

    `games`: filas (game_id, season, home, away, home_win, margin) en orden cronológico.
    Devuelve {(game_id, team_id): elo antes del partido} y {team_id: elo después de su último partido}.
    Entre temporadas cada equipo regresa 25 % hacia la media.
    """
    rating, season_of, pre = {}, {}, {}
    for game_id, season, home, away, home_win, margin in games:
        for t in (home, away):
            r = rating.get(t, ELO_START)
            if season_of.get(t, season) != season:
                r = ELO_CARRY * r + (1 - ELO_CARRY) * ELO_START
            rating[t], season_of[t] = r, season
            pre[(game_id, t)] = r
        diff = rating[home] + ELO_HOME - rating[away]
        p_home = 1 / (1 + 10 ** (-diff / 400))
        winner_diff = diff if home_win else -diff
        mult = (abs(margin) + 3) ** 0.8 / (7.5 + 0.006 * winner_diff)  # margen de victoria, corregido por favorito
        delta = ELO_K * mult * ((1.0 if home_win else 0.0) - p_home)
        rating[home] += delta
        rating[away] -= delta
    return pre, rating


def main() -> None:
    spark = get_spark("gold_features")
    read = lambda layer, t: spark.read.format("delta").load(table_path(layer, t))
    games = read("silver", "games").where("is_valid")
    tg = read("silver", "team_game").join(read("silver", "team_style").drop("season", "game_date"),
                                          ["game_id", "team_id"], "left")
    styles = sorted(c for c in tg.columns if "_style_" in c and c.endswith("_prob"))
    base = METRICS + styles

    ordered = games.orderBy("game_date", "game_id").select(
        "game_id", "season", "team_id_home", "team_id_away", "home_win", F.col("pts_home") - F.col("pts_away")).collect()
    pre, post = elo([tuple(r) for r in ordered])
    elo_df = spark.createDataFrame([(g, t, r) for (g, t), r in pre.items()], "game_id string, team_id bigint, elo_pre double")

    w = Window.partitionBy("team_id").orderBy("game_date", "game_id")
    # ponytail: ventanas sobre toda la historia del equipo (cruzan temporadas), sin encoger hacia la media de la liga
    prev = {f"{c}_l{n}": F.avg(F.col(c).cast("double")).over(w.rowsBetween(-n, -1)) for c in base for n in WINDOWS}
    incl = {f"{c}_l{n}": F.avg(F.col(c).cast("double")).over(w.rowsBetween(-(n - 1), 0)) for c in base for n in WINDOWS}
    rest = F.least(F.datediff("game_date", F.lag("game_date").over(w)), F.lit(MAX_REST))
    tf = (tg.join(elo_df, ["game_id", "team_id"])
          .select("game_id", "team_id", "opp_team_id", "season", "game_date", "is_home", "won", "elo_pre",
                  F.coalesce(rest, F.lit(MAX_REST)).alias("rest_days"), *[e.alias(k) for k, e in prev.items()]))
    tf = tf.withColumn("is_back_to_back", F.col("rest_days") == 1)
    tf.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .partitionBy("season").save(table_path("gold", "team_features"))

    # Estado "hoy" = ventanas que incluyen el último partido + Elo después de ese partido.
    last = Window.partitionBy("team_id").orderBy(F.desc("game_date"), F.desc("game_id"))
    elo_post = spark.createDataFrame(list(post.items()), "team_id bigint, elo_pre double")
    latest = (tg.select("team_id", "game_date", *[e.alias(k) for k, e in incl.items()],
                        F.row_number().over(last).alias("rn"))
              .where("rn = 1").drop("rn").withColumnRenamed("game_date", "last_game_date").join(elo_post, "team_id"))
    latest.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(table_path("gold", "latest_team_features"))

    feats = [c for c in tf.columns if c not in ("game_id", "team_id", "opp_team_id", "season", "game_date",
                                                "is_home", "won")]
    a = tf.select("game_id", "season", "game_date", F.col("team_id").alias("team_id_a"),
                  F.col("opp_team_id").alias("team_id_b"), F.col("is_home").alias("is_home_a"),
                  F.col("won").alias("a_won"), *[F.col(c).alias(f"a_{c}") for c in feats])
    b = tf.select("game_id", F.col("team_id").alias("team_id_b"), *[F.col(c).alias(f"b_{c}") for c in feats])
    m = a.join(b, ["game_id", "team_id_b"])
    m.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .partitionBy("season").save(table_path("gold", "matchups"))

    n_valid, n_m = games.count(), spark.read.format("delta").load(table_path("gold", "matchups")).count()
    print(f"GOLD matchups: {n_m} (2 x válidos = {2 * n_valid}) · team_features: {tf.count()} · latest: {latest.count()}")


if __name__ == "__main__":
    main()
