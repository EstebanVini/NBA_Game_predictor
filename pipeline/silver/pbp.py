"""Eventos de play-by-play limpios, compartidos por games_clean y team_game.

Códigos `eventmsgtype` de stats.nba.com: 1 tiro anotado, 2 tiro fallado, 3 tiro libre, 4 rebote, 5 pérdida.
"""
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.common.paths import table_path

SEASON_TYPES = ["Regular Season", "Playoffs"]
TEAM_IDS = (1610612737, 1610612766)  # rango de team_id de las 30 franquicias


def _text(c: str) -> Column:
    return F.when(F.trim(c) != "", F.col(c))


def events(spark: SparkSession) -> DataFrame:
    e = (spark.read.format("delta").load(table_path("bronze", "pbp"))
         .where(F.col("season_type").isin(SEASON_TYPES))
         .dropDuplicates(["game_id", "eventnum"]))  # el origen repite ~0.01 % de los eventos
    t, desc = F.col("eventmsgtype"), F.coalesce(_text("homedescription"), _text("visitordescription"))
    # Acciones de equipo (rebote/pérdida de equipo) traen el team_id en player1_id.
    team = F.coalesce("player1_team_id", F.when(F.col("player1_id").between(*TEAM_IDS), F.col("player1_id")))
    is_fga, is_fta, is_miss = t.isin(1, 2), t == 3, desc.contains("MISS")
    is_3 = is_fga & desc.contains("3PT")
    return e.select(
        "game_id", "season", "season_type", "eventnum", "period", "score",
        t.alias("type"), team.alias("team_id"),
        (_text("homedescription").isNotNull() & _text("visitordescription").isNull()).alias("home_side"),
        (_text("visitordescription").isNotNull() & _text("homedescription").isNull()).alias("away_side"),
        is_fga.alias("fga"), (t == 1).alias("fgm"), is_3.alias("fg3a"), (is_3 & (t == 1)).alias("fg3m"),
        is_fta.alias("fta"), (is_fta & ~is_miss).alias("ftm"),
        # Solo rebotes de jugador, como el box score oficial: los "de equipo" (bola muerta entre tiros libres,
        # balón afuera) inflaban el % de rebote ofensivo de ~23 % a ~31 % en 2015-16.
        ((t == 2) | (is_fta & is_miss)).alias("miss"), ((t == 4) & F.col("player1_team_id").isNotNull()).alias("reb"),
        (t == 5).alias("tov"),
        ((t == 1) & (F.coalesce("player2_id", F.lit(0)) > 0)).alias("ast"),
        (F.when(t == 1, F.when(is_3, 3).otherwise(2)).when(is_fta & ~is_miss, 1).otherwise(0)).alias("pts"),
    )


def on_game_teams(ev: DataFrame, teams: DataFrame) -> DataFrame:
    """Reasigna team_id a uno de los dos equipos del partido (`teams`: game_id, team_id_home, team_id_away).

    En 1996-2002 parte de los eventos de Charlotte viene con el team_id de la franquicia que se mudó a Nueva
    Orleans (1610612740): un tercer equipo en el partido. Se asigna por el lado de la descripción.
    """
    home, away, team = F.col("team_id_home"), F.col("team_id_away"), F.col("team_id")
    fixed = F.when(team.isin(home, away), team).when(F.col("home_side"), home).when(F.col("away_side"), away)
    return ev.join(teams, "game_id").withColumn("team_id", fixed).drop("team_id_home", "team_id_away")
