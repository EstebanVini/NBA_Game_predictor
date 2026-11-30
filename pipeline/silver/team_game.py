"""silver/team_game: una fila por equipo y partido (PLAN §7.2).

Conteos del box score oficial de silver/games (Kaggle + LeagueGameLog); zonas de tiro de bronze/shots;
puntos en transición de bronze/pbp. Las métricas del rival se repiten con prefijo `opp_` (lo que el equipo permite).
"""
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from pipeline.common.paths import table_path
from pipeline.common.quality import check
from pipeline.common.spark_session import get_spark
from pipeline.silver.games_clean import clock_s

BOX = ["pts", "fgm", "fga", "fg3m", "fg3a", "ftm", "fta", "oreb", "dreb", "ast", "stl", "blk", "tov"]
TRANSITION_S = 6  # tiro anotado a ≤ 6 s de un robo de posesión (rebote defensivo o pérdida rival)


def side_rows(g):
    """silver/games (local/visitante) -> 2 filas por partido."""
    keep = ["game_id", "game_date", "season", "season_type", "is_valid", "min"]
    one = lambda me, op, home: g.select(
        *keep, F.col(f"team_id_{me}").alias("team_id"), F.col(f"team_id_{op}").alias("opp_team_id"), F.lit(home).alias("is_home"),
        *[F.col(f"{c}_{me}").alias(c) for c in BOX],
    )
    return one("home", "away", True).unionByName(one("away", "home", False))


def shot_zones(shots):
    rim, mid = F.col("shot_zone_basic") == "Restricted Area", F.col("shot_zone_basic") == "Mid-Range"
    return shots.groupBy("game_id", "team_id").agg(
        F.count("*").alias("_shots"),
        F.sum(rim.cast("int")).alias("_rim_a"),
        F.sum((rim & (F.col("shot_made_flag") == 1)).cast("int")).alias("_rim_m"),
        F.sum(mid.cast("int")).alias("_mid_a"),
    )


def transition_pts(pbp):
    """Puntos de tiros de campo anotados a ≤ TRANSITION_S s de: pérdida del rival, o rebote propio tras fallo del rival.

    ponytail: heurística sin posesiones explícitas (ignora tiros libres y faltas en transición); techo ≈ definición de
    pbpstats. Mejorar reconstruyendo posesiones si el modelo lo pide.
    """
    team = F.coalesce("player1_team_id", F.when(F.col("player1_id").between(1610612737, 1610612766), F.col("player1_id")))
    ev = pbp.filter(F.col("eventmsgtype").isin(1, 2, 4, 5)).select(
        "game_id", "period", "eventnum", "eventmsgtype", team.alias("team_id"), clock_s().alias("clock"),
        F.when(F.concat_ws(" ", "homedescription", "visitordescription").contains("3PT"), 3).otherwise(2).alias("val"),
    )
    w = Window.partitionBy("game_id", "period").orderBy(F.desc("clock"), "eventnum")
    ev = ev.select("*", *[F.lag(c, k).over(w).alias(f"{c}{k}") for k in (1, 2) for c in ("eventmsgtype", "team_id", "clock")])
    fast = (F.col("clock1") - F.col("clock")) <= TRANSITION_S
    steal = (F.col("eventmsgtype1") == 5) & (F.col("team_id1") != F.col("team_id"))
    dreb = (F.col("eventmsgtype1") == 4) & (F.col("team_id1") == F.col("team_id")) & (F.col("eventmsgtype2") == 2) & (F.col("team_id2") != F.col("team_id"))
    return (
        ev.filter((F.col("eventmsgtype") == 1) & fast & (steal | dreb))
        .groupBy("game_id", "team_id").agg(F.sum("val").alias("_trans_pts"))
    )


def metrics(t):
    """Tasas a partir de los conteos propios y del rival (columnas opp_<conteo> ya presentes)."""
    div = lambda a, b: F.when(b > 0, a / b)
    poss = F.col("fga") - F.col("oreb") + F.col("tov") + 0.44 * F.col("fta")
    return (
        t.withColumn("possessions", poss)
        .withColumn("pace", div(F.col("possessions") * 240, F.col("min")))  # por 48 min
        .withColumn("off_rtg", div(100 * F.col("pts"), F.col("possessions")))
        .withColumn("def_rtg", div(100 * F.col("opp_pts"), F.col("possessions")))
        .withColumn("won", F.col("pts") > F.col("opp_pts"))
        .withColumn("fg3a_rate", div(F.col("fg3a"), F.col("fga")))
        .withColumn("fg3_pct", div(F.col("fg3m"), F.col("fg3a")))
        .withColumn("rim_fga_rate", div(F.col("_rim_a"), F.col("_shots")))
        .withColumn("rim_fg_pct", div(F.col("_rim_m"), F.col("_rim_a")))
        .withColumn("midrange_fga_rate", div(F.col("_mid_a"), F.col("_shots")))
        .withColumn("ftr", div(F.col("fta"), F.col("fga")))
        .withColumn("tov_rate", div(F.col("tov"), F.col("possessions")))
        .withColumn("oreb_rate", div(F.col("oreb"), F.col("oreb") + F.col("opp_dreb")))
        .withColumn("dreb_rate", div(F.col("dreb"), F.col("dreb") + F.col("opp_oreb")))
        .withColumn("ast_rate", div(F.col("ast"), F.col("fgm")))
        # Sin pbp del partido -> null (no 0).
        .withColumn("transition_pts_share", div(F.col("_trans_pts"), F.col("pts")))
    )


RATES = ["possessions", "pace", "off_rtg", "def_rtg", "fg3a_rate", "fg3_pct", "rim_fga_rate", "rim_fg_pct", "midrange_fga_rate",
         "ftr", "tov_rate", "oreb_rate", "dreb_rate", "ast_rate", "transition_pts_share"]


def build(games, pbp, shots):
    t = side_rows(games)
    opp_box = t.select("game_id", F.col("team_id").alias("opp_team_id"), *[F.col(c).alias(f"opp_{c}") for c in BOX])
    has_pbp = pbp.select("game_id").distinct()
    t = (
        t.join(opp_box, ["game_id", "opp_team_id"])
        .join(shot_zones(shots), ["game_id", "team_id"], "left")
        .join(transition_pts(pbp), ["game_id", "team_id"], "left")
        .join(has_pbp.withColumn("_has_pbp", F.lit(True)), "game_id", "left")  # con pbp y sin transiciones -> 0
        .withColumn("_trans_pts", F.when(F.col("_has_pbp"), F.coalesce("_trans_pts", F.lit(0))))
    )
    t = metrics(t)
    opp = t.select("game_id", F.col("team_id").alias("opp_team_id"), *[F.col(c).alias(f"opp_{c}") for c in RATES])
    return t.join(opp, ["game_id", "opp_team_id"]).drop("min", "_shots", "_rim_a", "_rim_m", "_mid_a", "_trans_pts", "_has_pbp")


def team_game(spark) -> int:
    load = lambda layer, t: spark.read.format("delta").load(table_path(layer, t))
    games = load("silver", "games")
    n_games = games.count()
    seasons = games.select("season").distinct()
    pbp, shots = load("bronze", "pbp").join(F.broadcast(seasons), "season"), load("bronze", "shots").join(F.broadcast(seasons), "season")
    out = build(games, pbp, shots)
    path = table_path("silver", "team_game")
    out.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("season").save(path)
    # PLAN §3.4: exactamente 2 filas por partido.
    return check(load("silver", "team_game"), "silver/team_game", unique=["game_id", "team_id"],
                 not_null=["team_id", "opp_team_id", "pts", "opp_pts", "possessions"], rows=2 * n_games)


if __name__ == "__main__":
    t = time.time()
    team_game(get_spark("team_game"))
    print(f"team_game: {time.time() - t:.0f}s")
