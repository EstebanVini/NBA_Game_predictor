"""Tipos de las columnas que usa el pipeline, por fuente.

Los CSV se leen como texto y se castea **por nombre** (no por posición): si una columna falta, el select
falla en vez de cargar basura. Las columnas no listadas se quedan como texto (bronze = crudo).
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# nba_data (stats.nba.com play-by-play v2); mismo encabezado de 1996 a 2024.
PBP = {
    "game_id": "string", "eventnum": "int", "eventmsgtype": "int", "eventmsgactiontype": "int", "period": "int",
    "pctimestring": "string", "homedescription": "string", "visitordescription": "string",
    "score": "string", "scoremargin": "string",
    "player1_id": "bigint", "player1_team_id": "bigint", "player2_id": "bigint", "player2_team_id": "bigint",
    "player3_id": "bigint", "player3_team_id": "bigint",
}

# nba_data shot chart detail.
SHOTS = {
    "game_id": "string", "game_event_id": "int", "player_id": "bigint", "team_id": "bigint", "period": "int",
    "minutes_remaining": "int", "seconds_remaining": "int", "event_type": "string", "action_type": "string",
    "shot_type": "string", "shot_zone_basic": "string", "shot_zone_area": "string", "shot_distance": "int",
    "loc_x": "int", "loc_y": "int", "shot_made_flag": "int",
}

# Kaggle wyattowalsh/basketball, csv/game.csv (una fila por partido, columnas _home/_away).
GAMES = {
    "game_id": "string", "season_id": "string", "season_type": "string",
    "team_id_home": "bigint", "team_id_away": "bigint", "pts_home": "int", "pts_away": "int", "wl_home": "string",
}

# JSONL de preprocess_sportvu. Un moment mezcla números, null y una lista: se lee como texto y las
# posiciones se parsean aparte (Spark guarda el JSON crudo cuando el esquema dice string).
TRACKING_JSON = "gameid STRING, gamedate STRING, eventId STRING, moments ARRAY<ARRAY<STRING>>"
POSITIONS = "ARRAY<ARRAY<DOUBLE>>"


def typed(df: DataFrame, types: dict) -> DataFrame:
    """Nombres en minúscula, casteo por nombre y game_id de 10 caracteres (§3.2)."""
    df = df.toDF(*[c.lower() for c in df.columns])
    cols = [F.col(c).cast(t).alias(c) for c, t in types.items()]
    rest = [c for c in df.columns if c not in types]
    return df.select(*cols, *rest).withColumn("game_id", F.lpad("game_id", 10, "0"))


def season_from_year(year: Column) -> Column:
    """2015 -> '2015-16'."""
    y = year.cast("int")
    return F.concat(y.cast("string"), F.lit("-"), F.lpad(((y + 1) % 100).cast("string"), 2, "0"))
