import json

import pytest

from pipeline.bronze.ingest_games import ingest_games
from pipeline.bronze.ingest_pbp import ingest_nba_data
from pipeline.common.paths import table_path
from pipeline.common.schemas import PBP
from pipeline.common.spark_session import get_spark

PBP_ROW = "{gid},1,12,0,1,7:08 PM,12:00,,,,2 - 0,TIE,0,0,,0,,,,0,0,,0,,,,0,0,,0,,,,0"
GAME_HEAD = ",".join(
    ["season_id,team_id_home,team_abbreviation_home,team_name_home,game_id,game_date,matchup_home,wl_home,min"]
    + [c + "_home" for c in "fgm fga fg_pct fg3m fg3a fg3_pct ftm fta ft_pct oreb dreb reb ast stl blk tov pf pts plus_minus video_available".split()]
    + ["team_id_away,team_abbreviation_away,team_name_away,matchup_away,wl_away"]
    + [c + "_away" for c in "fgm fga fg_pct fg3m fg3a fg3_pct ftm fta ft_pct oreb dreb reb ast stl blk tov pf pts plus_minus video_available".split()]
    + ["season_type"]
)


def game_row(season_id, gid, pts="100.0", nulls=False):
    v = ["" if nulls else "1.0"] * 20
    v[17] = pts
    return f"{season_id},1,AAA,A,{gid},1996-11-01 00:00:00,m,W,240," + ",".join(v) + ",2,BBB,B,m,L," + ",".join(v) + ",Regular Season"


@pytest.fixture
def spark(tmp_path, monkeypatch):
    monkeypatch.setenv("SPARK_MASTER_URL", "local[*]")
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    return get_spark("test_bronze")


def test_pbp_lpad_season_y_log(spark, tmp_path):
    d = tmp_path / "raw" / "nba_data"
    d.mkdir(parents=True)
    head = ",".join(PBP.fieldNames()).upper()
    (d / "nbastats_1996.csv").write_text(head + "\n" + PBP_ROW.format(gid=29600001) + "\n")
    (d / "nbastats_po_2024.csv").write_text(head + "\n" + PBP_ROW.format(gid=42400101) + "\n")
    ingest_nba_data(spark, "nbastats", PBP, "pbp")
    got = {r.game_id: (r.season, r.season_type) for r in spark.read.format("delta").load(table_path("bronze", "pbp")).collect()}
    assert got == {"0029600001": ("1996-97", "Regular Season"), "0042400101": ("2024-25", "Playoffs")}
    log = spark.read.format("delta").load(table_path("bronze", "ingestion_log")).collect()
    assert sorted((r.source, r.rows) for r in log) == [("pbp", 1), ("pbp", 1)] and all(r.bytes > 0 for r in log)


def test_games_season_y_dedupe(spark, tmp_path):
    f = tmp_path / "game.csv"
    # game_id duplicado: gana la fila con menos nulos.
    f.write_text("\n".join([GAME_HEAD, game_row(21996, 29600001, "98.0", nulls=True), game_row(21996, "0029600001"), game_row(42000, "0042000101")]) + "\n")
    gl = tmp_path / "gamelog"
    gl.mkdir()
    head = ["SEASON_ID", "TEAM_ID", "GAME_ID", "GAME_DATE", "MATCHUP", "WL", "PTS"]
    rows = [["22023", 1, "0022300001", "2023-10-24", "AAA vs. BBB", "W", 110], ["22023", 2, "0022300001", "2023-10-24", "BBB @ AAA", "L", 99],
            ["22023", 3, "0022300002", "2023-10-24", "CCC @ DDD", "L", 90]]  # sin el lado local: se descarta
    (gl / "2023-24_Regular_Season.json").write_text(json.dumps({"resultSets": [{"headers": head, "rowSet": rows}]}))
    assert ingest_games(spark, str(f), str(gl)) == 1
    rows = {r.game_id: r for r in spark.read.format("delta").load(table_path("bronze", "games")).collect()}
    assert sorted(rows) == ["0022300001", "0029600001", "0042000101"]
    g = rows["0022300001"]
    assert (g.season, g.team_id_home, g.team_id_away, g.pts_home, g.pts_away, str(g.game_date)) == ("2023-24", 1, 2, 110, 99, "2023-10-24")
    assert rows["0029600001"].season == "1996-97" and rows["0029600001"].pts_home == 100
    assert rows["0042000101"].season == "2000-01"


@pytest.mark.data
def test_bronze_tables_readable():
    spark = get_spark("test_bronze_data")
    for t in ["games", "pbp", "shots", "ingestion_log", "tracking"]:
        assert spark.read.format("delta").load(table_path("bronze", t)).limit(1).count() == 1, t


@pytest.mark.data
def test_games_game_id_unique():
    df = get_spark("test_bronze_data").read.format("delta").load(table_path("bronze", "games"))
    assert df.count() == df.select("game_id").distinct().count()
