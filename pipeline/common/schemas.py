"""Esquemas explícitos de los CSV crudos (nombres originales; bronze los pasa a minúsculas)."""
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType


def _schema(spec: str) -> StructType:
    # spec: "col:tipo ..." con tipo en {s, l, i, d} (string, long, int, double)
    t = {"s": StringType(), "l": LongType(), "i": IntegerType(), "d": DoubleType()}
    return StructType([StructField(c, t[k]) for c, k in (p.split(":") for p in spec.split())])


_STATS = "fgm:d fga:d fg_pct:d fg3m:d fg3a:d fg3_pct:d ftm:d fta:d ft_pct:d oreb:d dreb:d reb:d ast:d stl:d blk:d tov:d pf:d pts:d plus_minus:d video_available:d".split()
_side = lambda s: " ".join(f"{c.split(':')[0]}_{s}:{c.split(':')[1]}" for c in _STATS)

# Los conteos llegan como "25.0": se leen double y bronze los castea a int (ver ingest_games).
# game_date llega como "1946-11-01 00:00:00": se lee string y bronze lo pasa a date.
GAMES = _schema(
    "season_id:s team_id_home:l team_abbreviation_home:s team_name_home:s game_id:s game_date:s matchup_home:s wl_home:s min:d "
    + _side("home")
    + " team_id_away:l team_abbreviation_away:s team_name_away:s matchup_away:s wl_away:s "
    + _side("away")
    + " season_type:s"
)

_P = lambda n: f"PERSON{n}TYPE:i PLAYER{n}_ID:l PLAYER{n}_NAME:s PLAYER{n}_TEAM_ID:l PLAYER{n}_TEAM_CITY:s PLAYER{n}_TEAM_NICKNAME:s PLAYER{n}_TEAM_ABBREVIATION:s"
# SCORE ("2 - 0") y SCOREMARGIN (puede ser "TIE") son string.
PBP = _schema(
    "GAME_ID:s EVENTNUM:i EVENTMSGTYPE:i EVENTMSGACTIONTYPE:i PERIOD:i WCTIMESTRING:s PCTIMESTRING:s "
    "HOMEDESCRIPTION:s NEUTRALDESCRIPTION:s VISITORDESCRIPTION:s SCORE:s SCOREMARGIN:s "
    + " ".join(_P(n) for n in (1, 2, 3))
    + " VIDEO_AVAILABLE_FLAG:i"
)

# GAME_DATE llega como "20231114": string, bronze lo pasa a date.
SHOTS = _schema(
    "GRID_TYPE:s GAME_ID:s GAME_EVENT_ID:i PLAYER_ID:l PLAYER_NAME:s TEAM_ID:l TEAM_NAME:s PERIOD:i MINUTES_REMAINING:i SECONDS_REMAINING:i "
    "EVENT_TYPE:s ACTION_TYPE:s SHOT_TYPE:s SHOT_ZONE_BASIC:s SHOT_ZONE_AREA:s SHOT_ZONE_RANGE:s SHOT_DISTANCE:i LOC_X:i LOC_Y:i "
    "SHOT_ATTEMPTED_FLAG:i SHOT_MADE_FLAG:i GAME_DATE:s HTM:s VTM:s"
)
