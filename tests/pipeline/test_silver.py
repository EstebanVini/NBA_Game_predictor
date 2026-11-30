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


def test_team_game_build(spark):
    from pipeline.silver.team_game import BOX, build

    box = lambda pts, fga, oreb, dreb, tov, fta: dict(pts=pts, fgm=40, fga=fga, fg3m=10, fg3a=30, ftm=15, fta=fta, oreb=oreb, dreb=dreb,
                                                     ast=20, stl=5, blk=3, tov=tov)
    h, a = box(100, 90, 10, 30, 12, 20), box(95, 85, 8, 35, 15, 25)
    g = spark.createDataFrame([dict(game_id="g1", game_date=dt.date(2015, 11, 1), season="2015-16", season_type="Regular Season",
                                    is_valid=True, min=240, team_id_home=1, team_id_away=2,
                                    **{f"{k}_home": v for k, v in h.items()}, **{f"{k}_away": v for k, v in a.items()})])
    P = "game_id string, period int, eventnum int, eventmsgtype int, player1_id long, player1_team_id long, pctimestring string, " \
        "homedescription string, visitordescription string"
    pbp = spark.createDataFrame([
        ("g1", 1, 1, 5, 9, 2, "11:00", None, "turnover"),         # pérdida de 2
        ("g1", 1, 2, 1, 7, 1, "10:56", "3PT Jump Shot", None),    # 1 anota triple 4 s después -> transición 3
        ("g1", 1, 3, 2, 8, 2, "10:30", None, "MISS"),             # fallo de 2
        ("g1", 1, 4, 4, 6, 1, "10:28", "REBOUND", None),          # rebote defensivo de 1
        ("g1", 1, 5, 1, 7, 1, "10:00", "Layup", None),            # 28 s después del rebote: no es transición
    ], P)
    shots = spark.createDataFrame([("g1", 1, "Restricted Area", 1), ("g1", 1, "Mid-Range", 0), ("g1", 2, "Restricted Area", 0)],
                                  "game_id string, team_id long, shot_zone_basic string, shot_made_flag int")
    rows = {r.team_id: r for r in build(g, pbp, shots).collect()}
    assert set(rows) == {1, 2} and rows[1].is_home and not rows[2].is_home and rows[1].won and not rows[2].won
    assert rows[1].possessions == 90 - 10 + 12 + 0.44 * 20 and rows[1].opp_possessions == rows[2].possessions
    assert rows[1].oreb_rate == 10 / (10 + 35) and rows[1].rim_fga_rate == 0.5 and rows[1].rim_fg_pct == 1.0
    assert rows[1].transition_pts_share == 3 / 100 and rows[2].transition_pts_share == 0  # 2 tiene pbp, sin transiciones
    assert rows[2].rim_fga_rate == 1.0 and rows[2].midrange_fga_rate == 0 and rows[1].opp_rim_fga_rate == 1.0
    assert all(c in rows[1] for c in BOX)


@pytest.mark.data
def test_team_game_two_rows_per_valid_game():
    spark = get_spark("test_silver_data")
    tg = spark.read.format("delta").load(table_path("silver", "team_game")).filter("is_valid")
    valid = spark.read.format("delta").load(table_path("silver", "games")).filter("is_valid")
    per_game = tg.groupBy("game_id").count()
    assert per_game.filter("count != 2").count() == 0
    assert per_game.count() == valid.count()


@pytest.mark.data
def test_data_dictionary_covers_silver():
    from pathlib import Path

    doc = (Path(__file__).parents[2] / "docs" / "data_dictionary.md").read_text()
    spark = get_spark("test_silver_data")
    for t in ["games", "team_game", "tracking_team_game", "data_quality_issues"]:
        section = doc.split(f"## silver/{t}\n", 1)[1].split("\n## ", 1)[0]
        cols = spark.read.format("delta").load(table_path("silver", t)).columns
        assert not [c for c in cols if f"`{c}`" not in section], t
