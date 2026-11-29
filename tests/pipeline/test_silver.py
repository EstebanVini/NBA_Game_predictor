import datetime as dt

import pytest

from pipeline.common.paths import table_path
from pipeline.common.quality import check
from pipeline.common.spark_session import get_spark
from pipeline.silver.games_clean import games_clean


@pytest.fixture
def spark(tmp_path, monkeypatch):
    monkeypatch.setenv("SPARK_MASTER_URL", "local[*]")
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    return get_spark("test_silver")


def save(spark, rows, schema, table, layer="bronze"):
    spark.createDataFrame(rows, schema).write.format("delta").mode("overwrite").save(table_path(layer, table))


def test_check(spark):
    df = spark.createDataFrame([(1, "a"), (1, None)], "k int, v string")
    assert check(df, "ok", rows=2) == 2
    with pytest.raises(ValueError, match="nulos.*duplicados"):
        check(df, "mal", unique=["k"], not_null=["v"])


def test_games_clean_valida_contra_pbp(spark):
    d = dt.date(2015, 11, 1)
    g = [  # season, season_type, game_id, game_date, home, away, pts_home, pts_away, wl_home
        ("2015-16", "Regular Season", "0021500001", d, 1, 2, 100, 90, "W"),  # coincide
        ("2015-16", "Regular Season", "0021500002", d, 1, 2, 100, 90, "W"),  # pbp dice otra cosa
        ("2015-16", "Regular Season", "0021500003", d, 1, 2, 80, 95, "L"),   # sin pbp
        ("2015-16", "Pre Season", "0011500001", d, 1, 2, 80, 95, "L"),       # fuera del plan
    ]
    save(spark, g, "season string, season_type string, game_id string, game_date date, team_id_home long, team_id_away long, "
                   "pts_home int, pts_away int, wl_home string", "games")
    p = [  # el último score es el del periodo 4 con menor reloj, no el de mayor eventnum
        ("2015-16", "Regular Season", "0021500001", 1, 4, "0:01", "90 - 100"),
        ("2015-16", "Regular Season", "0021500001", 9, 4, "0:30", "88 - 98"),
        ("2015-16", "Regular Season", "0021500002", 1, 4, "0:00", "90 - 99"),
        ("2015-16", "Regular Season", "0021500099", 1, 4, "0:00", "1 - 2"),  # pbp sin partido
    ]
    save(spark, p, "season string, season_type string, game_id string, eventnum int, period int, pctimestring string, score string", "pbp")

    c = games_clean(spark)
    assert c == {"score_mismatch": 1, "no_pbp": 1, "not_in_games": 1, "games": 3, "invalid": 2}
    rows = {r.game_id: r for r in spark.read.format("delta").load(table_path("silver", "games")).collect()}
    assert rows["0021500001"].is_valid and rows["0021500001"].home_win
    assert not rows["0021500002"].is_valid and not rows["0021500003"].home_win
