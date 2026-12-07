"""Silver sobre un bronze mínimo construido a mano, con resultados calculados de antemano."""
import pytest

ATL, DET = 1610612737, 1610612765
PBP_COLS = ("game_id season season_type eventnum eventmsgtype period homedescription visitordescription "
            "score player1_id player1_team_id player2_id").split()
G1, G2 = "0021500001", "0021500002"


def pbp_rows():
    r = lambda g, n, t, home, away, score, p1, team, p2=None: (g, "2015-16", "Regular Season", n, t, 1, home, away,
                                                                 score, p1, team, p2)
    return [
        r(G1, 1, 1, "Millsap 12' Jump Shot (2 PTS)", "", "0 - 2", 1, ATL),
        r(G1, 1, 1, "Millsap 12' Jump Shot (2 PTS)", "", "0 - 2", 1, ATL),     # duplicado del origen
        r(G1, 2, 2, "", "MISS Morris 3PT Jump Shot", None, 2, DET),
        r(G1, 3, 4, "", "Drummond REBOUND", None, 3, DET),                      # ofensivo (falló DET)
        r(G1, 4, 1, "", "Morris 3PT Jump Shot (3 PTS) (Jackson 1 AST)", "3 - 2", 2, DET, 4),
        r(G1, 5, 5, "Teague Bad Pass Turnover", "", None, 5, ATL),
        r(G1, 6, 3, "", "Morris Free Throw 1 of 1 (4 PTS)", "4 - 2", 2, DET),
        r(G1, 7, 2, "MISS Horford Jump Shot", "", None, 6, ATL),
        r(G1, 8, 4, "", "Pistons Rebound", None, DET, None),                    # rebote de equipo: no cuenta
        r(G1, 9, 2, "", "MISS Morris Jump Shot", None, 2, DET),
        r(G1, 10, 4, "Mourning REBOUND", "", None, 7, 1610612740),              # 3er team_id (Charlotte 1996-02)
        # G2: Kaggle dice otro marcador -> inválido
        r(G2, 1, 1, "Millsap Layup (2 PTS)", "", "0 - 2", 1, ATL),
        r(G2, 2, 1, "", "Morris Layup (2 PTS)", "2 - 2", 2, DET),
        r(G2, 3, 1, "", "Morris Layup (2 PTS)", "4 - 2", 2, DET),
    ]


@pytest.fixture
def spark(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("SPARK_MASTER_URL", "local[2]")
    from pipeline.common.paths import table_path
    from pipeline.common.spark_session import get_spark
    s = get_spark("test_silver")
    save = lambda df, t: df.write.format("delta").mode("overwrite").save(table_path("bronze", t))
    save(s.createDataFrame(pbp_rows(), "game_id string, season string, season_type string, eventnum int, "
         "eventmsgtype int, period int, homedescription string, visitordescription string, score string, "
         "player1_id bigint, player1_team_id bigint, player2_id bigint"), "pbp")
    save(s.createDataFrame([
        (G1, 1, 1, ATL, 1, 11, 30, "Mid-Range", 1, "20151027", "2015-16"),
        (G1, 2, 2, DET, 1, 11, 20, "Right Corner 3", 0, "20151027", "2015-16"),
        (G1, 4, 2, DET, 1, 11, 10, "Above the Break 3", 1, "20151027", "2015-16"),
        (G1, 7, 6, ATL, 1, 10, 50, "Restricted Area", 0, "20151027", "2015-16"),
        (G2, 1, 1, ATL, 1, 11, 0, "Restricted Area", 1, "20151028", "2015-16"),
    ], "game_id string, game_event_id int, player_id bigint, team_id bigint, period int, minutes_remaining int, "
       "seconds_remaining int, shot_zone_basic string, shot_made_flag int, game_date string, season string"), "shots")
    save(s.createDataFrame([(G1, 2, 4, "Regular Season"), (G1, 2, 4, "Regular Season"), (G2, 2, 3, "Regular Season")],
                           "game_id string, pts_home int, pts_away int, season_type string"), "games")
    # Tracking: tiro de ATL registrado a 11:30 (690 s); el lanzamiento real es antes (reloj 692.x), cuando el balón
    # está en manos del tirador: defensores DET a 3 y 5 pies. En 690.x el balón ya se fue y el defensor está a 1 pie.
    trk = [(G1, 1, 0, 692.5, ATL, 1, 0.0, 0.0), (G1, 1, 0, 692.5, DET, 2, 3.0, 0.0),
           (G1, 1, 0, 692.5, DET, 3, 0.0, 5.0), (G1, 1, 0, 692.5, -1, -1, 0.5, 0.0),
           (G1, 1, 40, 692.46, ATL, 1, 0.4, 0.0), (G1, 1, 40, 692.46, ATL, 1, 0.4, 0.0),  # duplicado
           (G1, 1, 80, 692.42, ATL, 1, 0.8, 0.0),
           (G1, 1, 2000, 690.5, ATL, 1, 0.8, 0.0), (G1, 1, 2000, 690.5, DET, 2, 1.8, 0.0),
           (G1, 1, 2000, 690.5, -1, -1, 20.0, 0.0)]
    save(s.createDataFrame(trk, "game_id string, period int, ts_ms bigint, game_clock double, team_id bigint, "
                                "player_id bigint, x double, y double"), "tracking")
    return s


def test_silver(spark):
    from pipeline.common import quality
    from pipeline.common.paths import table_path
    from pipeline.silver import games_clean, team_game, tracking_team_game
    for job in (games_clean, team_game, tracking_team_game):
        job.main()
    read = lambda t: spark.read.format("delta").load(table_path("silver", t))

    g = {r.game_id: r for r in read("games").collect()}
    assert (g[G1].team_id_home, g[G1].team_id_away, g[G1].pts_home, g[G1].pts_away) == (ATL, DET, 2, 4)
    assert g[G1].is_valid and not g[G1].home_win and str(g[G1].game_date) == "2015-10-27"
    assert not g[G2].is_valid
    assert {r.issue for r in read("data_quality_issues").collect()} == {"marcador_vs_kaggle"}

    tg = {r.team_id: r for r in read("team_game").collect()}
    assert set(tg) == {ATL, DET}  # solo el partido válido, 2 filas
    d, a = tg[DET], tg[ATL]
    assert (d.fga, d.fg3a, d.fg3m, d.fta, d.ftm, d.pts, d.oreb, d.dreb, d.ast) == (3, 2, 1, 1, 1, 4, 1, 0, 1)
    assert (a.fga, a.tov, a.oreb, a.dreb, a.pts, a.is_home, a.won, d.won) == (2, 1, 0, 1, 2, True, False, True)
    assert d.possessions == pytest.approx(3 - 1 + 0 + 0.44) and a.possessions == pytest.approx(3)
    assert d.oreb_rate == 0.5 and a.dreb_rate == 0.5 and d.corner3_fga_rate == 0.5 and a.rim_fga_rate == 0.5
    assert a.opp_fg3a_rate == pytest.approx(2 / 3) and a.def_rtg == pytest.approx(100 * 4 / 2.44)

    trk = {r.team_id: r for r in read("tracking_team_game").collect()}
    assert trk[ATL].avg_closest_def_dist_on_shots == 3.0 and trk[DET].opp_avg_closest_def_dist == 3.0
    assert trk[ATL].avg_speed == pytest.approx(10.0)  # 0.4 ft cada 0.04 s, sin contar el duplicado

    q = quality.silver()
    assert q["team_game_vs_valid"] == 0 and q["games_duplicated_game_id"] == 0 and q["invalid_pct"] == 50.0


def test_diccionario_cubre_silver(spark):
    """Cada columna real de silver aparece en docs/data_dictionary.md bajo el encabezado de su tabla."""
    import re
    from pathlib import Path
    from pipeline.common.paths import table_path
    from pipeline.silver import games_clean, team_game, tracking_team_game
    for job in (games_clean, team_game, tracking_team_game):
        job.main()
    doc = Path(__file__).parents[2].joinpath("docs/data_dictionary.md").read_text()
    sections = dict(re.findall(r"### `silver/(\w+)`.*?\n(.*?)(?=\n### |\Z)", doc, re.S))
    for table in ("games", "data_quality_issues", "team_game", "tracking_team_game"):
        documented = set(re.findall(r"^\| `(\w+)` \|", sections[table], re.M))
        real = set(spark.read.format("delta").load(table_path("silver", table)).columns)
        assert real == documented, (table, real ^ documented)
