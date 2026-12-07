"""Ingesta bronze sobre fixtures mínimos (líneas reales de cada fuente) en un DATA_ROOT temporal."""
import json

import pytest

PBP_HEADER = ("GAME_ID,EVENTNUM,EVENTMSGTYPE,EVENTMSGACTIONTYPE,PERIOD,WCTIMESTRING,PCTIMESTRING,HOMEDESCRIPTION,"
              "NEUTRALDESCRIPTION,VISITORDESCRIPTION,SCORE,SCOREMARGIN,PERSON1TYPE,PLAYER1_ID,PLAYER1_NAME,"
              "PLAYER1_TEAM_ID,PLAYER1_TEAM_CITY,PLAYER1_TEAM_NICKNAME,PLAYER1_TEAM_ABBREVIATION,PERSON2TYPE,"
              "PLAYER2_ID,PLAYER2_NAME,PLAYER2_TEAM_ID,PLAYER2_TEAM_CITY,PLAYER2_TEAM_NICKNAME,"
              "PLAYER2_TEAM_ABBREVIATION,PERSON3TYPE,PLAYER3_ID,PLAYER3_NAME,PLAYER3_TEAM_ID,PLAYER3_TEAM_CITY,"
              "PLAYER3_TEAM_NICKNAME,PLAYER3_TEAM_ABBREVIATION,VIDEO_AVAILABLE_FLAG\n")
PBP_ROW = ("21500001,1,10,0,1,8:12 PM,12:00,Jump Ball Horford vs. Drummond: Tip to Ilyasova,\"\",\"\",\"\",\"\",4,"
           "201143,Al Horford,1610612737,Atlanta,Hawks,ATL,5,203083,Andre Drummond,1610612765,Detroit,Pistons,DET,"
           "5,101141,Ersan Ilyasova,1610612765,Detroit,Pistons,DET,1\n")
PBP_PO_ROW = "41500101,0,12,0,1,12:55 PM,12:00,,Start of 1st Period,,,,0,0,,,,,,0,0,,,,,,0,0,,,,,,0\n"
SHOTS = ("GRID_TYPE,GAME_ID,GAME_EVENT_ID,PLAYER_ID,PLAYER_NAME,TEAM_ID,TEAM_NAME,PERIOD,MINUTES_REMAINING,"
         "SECONDS_REMAINING,EVENT_TYPE,ACTION_TYPE,SHOT_TYPE,SHOT_ZONE_BASIC,SHOT_ZONE_AREA,SHOT_ZONE_RANGE,"
         "SHOT_DISTANCE,LOC_X,LOC_Y,SHOT_ATTEMPTED_FLAG,SHOT_MADE_FLAG,GAME_DATE,HTM,VTM\n"
         "Shot Chart Detail,21500001,6,200794,Paul Millsap,1610612737,Atlanta Hawks,1,11,0,Made Shot,"
         "Step Back Jump shot,2PT Field Goal,In The Paint (Non-RA),Right Side(R),8-16 ft.,12,76,95,1,1,20151027,ATL,DET\n")
# ponytail: encabezado de Kaggle reducido a las columnas que usa el pipeline; validar con game.csv real en F1.
GAMES = ("season_id,team_id_home,game_id,game_date,wl_home,pts_home,team_id_away,pts_away,season_type\n"
         "22015,1610612737,0021500001,2015-10-27 00:00:00,L,94,1610612765,106,Regular Season\n")
EVENT = {"gameid": "0021500001", "gamedate": "2015-10-27", "eventId": "1", "visitor": {}, "home": {},
         "moments": [[1, 1445990000000, 720.0, 24.0, None, [[-1, -1, 47.3, 25.1, 5.2], [1610612737, 201143, 45.1, 30.2, 0.0]]],
                     [1, 1445990000040, 719.96, None, None, [[-1, -1, 47.0, 25.0, 5.0]]]]}


@pytest.fixture
def lake(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("SPARK_MASTER_URL", "local[2]")
    nba, kag, svu = tmp_path / "raw/nba_data", tmp_path / "raw/kaggle/csv", tmp_path / "raw/sportvu_jsonl"
    for d in (nba, kag, svu):
        d.mkdir(parents=True)
    (nba / "nbastats_2015.csv").write_text(PBP_HEADER + PBP_ROW)
    (nba / "nbastats_po_2015.csv").write_text(PBP_HEADER + PBP_PO_ROW)
    (nba / "shotdetail_2015.csv").write_text(SHOTS)
    (kag / "game.csv").write_text(GAMES)
    (svu / "0021500001.jsonl").write_text(json.dumps(EVENT) + "\n")
    from pipeline.common.spark_session import get_spark
    return get_spark("test_bronze")


def test_ingesta_bronze(lake):
    from pipeline.bronze import ingest_games, ingest_nba_data, ingest_sportvu
    from pipeline.common.paths import table_path
    for job in (ingest_games, ingest_nba_data, ingest_sportvu):
        job.main()
    read = lambda t: lake.read.format("delta").load(table_path("bronze", t))

    pbp = {r.season_type: r for r in read("pbp").collect()}
    assert pbp["Regular Season"].game_id == "0021500001" and pbp["Regular Season"].player1_team_id == 1610612737
    assert pbp["Playoffs"].game_id == "0041500101" and {r.season for r in pbp.values()} == {"2015-16"}
    shot = read("shots").first()
    assert (shot.game_id, shot.shot_made_flag, shot.loc_x, shot.season) == ("0021500001", 1, 76, "2015-16")
    game = read("games").first()
    assert (game.game_id, game.season, str(game.game_date), game.pts_away) == ("0021500001", "2015-16", "2015-10-27", 106)

    trk = read("tracking").orderBy("ts_ms", "player_id").collect()
    assert len(trk) == 3  # 2 entidades en el 1er momento + 1 en el 2º
    assert (trk[0].team_id, trk[0].x, trk[0].shot_clock, trk[0].period) == (-1, 47.3, 24.0, 1)
    assert trk[2].shot_clock is None and trk[1].player_id == 201143

    log = {r.source: r.rows for r in read("ingestion_log").groupBy("source").sum("rows")
           .withColumnRenamed("sum(rows)", "rows").collect()}
    assert log == {"kaggle_games": 1, "nba_data_pbp": 2, "nba_data_shots": 1, "sportvu": 3}
    ingest_games.main()  # re-ingesta: idempotente, no duplica tabla ni log
    assert read("games").count() == 1 and read("ingestion_log").count() == 5


def test_quality_bronze(lake):
    from pipeline.bronze import ingest_games, ingest_nba_data, ingest_sportvu
    from pipeline.common import quality
    import os
    from pathlib import Path
    (Path(os.environ["DATA_ROOT"]) / "raw/sportvu_jsonl/0021500002.jsonl").write_text(
        json.dumps({**EVENT, "gameid": "0021500002", "moments": []}) + "\n")
    for job in (ingest_games, ingest_nba_data, ingest_sportvu):
        job.main()
    q = quality.bronze()
    assert q["games"] == q["games_distinct_game_id"] == 1 and q["games_duplicated_game_id"] == 0
    assert q["tracking_games"] == 1
    assert list(q["sportvu_files_without_rows"]) == ["0021500002.jsonl"]
