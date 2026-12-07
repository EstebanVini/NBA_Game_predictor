"""gold (features + modelo) sobre un silver sintético: 6 equipos, una temporada por split."""
import json
import random
from datetime import date, timedelta

import pytest

from pipeline.gold.features import METRICS

TEAMS = [1610612737 + i for i in range(6)]
SEASONS = {"2017-18": date(2017, 11, 1), "2020-21": date(2020, 11, 1), "2023-24": date(2023, 11, 1)}
EXTRA = ["fg3_pct", "rim_fg_pct"]  # columnas de team_game que no se promedian pero existen


@pytest.fixture
def spark(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("SPARK_MASTER_URL", "local[2]")
    from pipeline.common.paths import table_path
    from pipeline.common.spark_session import get_spark
    s = get_spark("test_gold")
    s.conf.set("spark.sql.shuffle.partitions", 4)
    rnd = random.Random(1)
    games, tg, style = [], [], []
    n = 0
    for season, start in SEASONS.items():
        for d in range(60):
            home, away = rnd.sample(TEAMS, 2)
            gid, day = f"{n:010d}", start + timedelta(days=d)
            n += 1
            # Equipos con id mayor son mejores: el modelo tiene señal.
            home_win = rnd.random() < 0.5 + (home - away) * 0.06 + 0.08
            pts_h, pts_a = (105, 98) if home_win else (97, 104)
            games.append((gid, season, day, home, away, pts_h, pts_a, True, home_win))
            for t, o, is_home, won, pts in ((home, away, True, home_win, pts_h), (away, home, False, not home_win, pts_a)):
                vals = [won] + [rnd.random() + (t - TEAMS[0]) * 0.1 for _ in METRICS[1:]] + [rnd.random() for _ in EXTRA]
                tg.append((gid, t, o, season, day, is_home, pts, *vals))
                style.append((gid, t, *[0.5, 0.5, 0.3, 0.7]))
    save = lambda df, layer, t: df.write.format("delta").mode("overwrite").save(table_path(layer, t))
    save(s.createDataFrame(games, "game_id string, season string, game_date date, team_id_home bigint, "
                                  "team_id_away bigint, pts_home int, pts_away int, is_valid boolean, home_win boolean"),
         "silver", "games")
    save(s.createDataFrame(tg, "game_id string, team_id bigint, opp_team_id bigint, season string, game_date date, "
                               "is_home boolean, pts bigint, won boolean, "
                               + ", ".join(f"{c} double" for c in METRICS[1:] + EXTRA)), "silver", "team_game")
    save(s.createDataFrame(style, "game_id string, team_id bigint, off_style_0_prob double, off_style_1_prob double, "
                                  "def_style_0_prob double, def_style_1_prob double"), "silver", "team_style")
    save(s.createDataFrame([("off", 0, "o0"), ("off", 1, "o1"), ("def", 0, "d0"), ("def", 1, "d1")],
                           "side string, style int, label string"), "silver", "style_catalog")
    save(s.createDataFrame([(t, f"T{i}", f"Team {i}", date(2024, 1, 1), t, f"T{i}", f"Team {i}")
                            for i, t in enumerate(TEAMS)],
                           "team_id_home bigint, team_abbreviation_home string, team_name_home string, game_date date, "
                           "team_id_away bigint, team_abbreviation_away string, team_name_away string"),
         "bronze", "games")
    return s


def test_elo():
    from pipeline.gold.features import elo
    pre, post = elo([("g1", "2015-16", 1, 2, True, 10), ("g2", "2016-17", 1, 2, False, -5)])
    assert pre[("g1", 1)] == pre[("g1", 2)] == 1500
    gain = pre[("g2", 1)] - 1500
    assert gain > 0 and pre[("g2", 2)] - 1500 == pytest.approx(-gain)  # el local ganó; regresión simétrica


def test_gold(spark, tmp_path):
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pipeline.common.paths import table_path
    from pipeline.gold import features, model
    features.main()
    read = lambda t: spark.read.format("delta").load(table_path("gold", t))
    m = read("matchups")
    assert m.count() == 2 * 180 and m.select("game_id", "team_id_a").distinct().count() == 360

    # Sin fuga (§3.1): recalcular a mano con partidos con fecha anterior y comparar.
    tg = spark.read.format("delta").load(table_path("silver", "team_game")).collect()
    rows = {(r.game_id, r.team_id_a): r for r in m.collect()}
    for (gid, team), r in random.Random(2).sample(sorted(rows.items()), 20):
        date_ = r.game_date
        prev = sorted((x for x in tg if x.team_id == team and (x.game_date, x.game_id) < (date_, gid)),
                      key=lambda x: (x.game_date, x.game_id))[-5:]
        expected = sum(x.off_rtg for x in prev) / len(prev) if prev else None
        assert r.a_off_rtg_l5 == pytest.approx(expected) if prev else r.a_off_rtg_l5 is None
        assert r.a_won_l5 == (pytest.approx(sum(x.won for x in prev) / len(prev)) if prev else None)

    model.main()
    meta = json.loads((tmp_path / "models" / "v1" / "model.json").read_text())
    teams = json.loads((tmp_path / "models" / "v1" / "teams.json").read_text())
    assert len(meta["coef"]) == len(meta["features"]) == len(meta["mean"]) and len(teams) == 6
    assert "x_style_1_0" in meta["features"] and meta["styles"] == {"off": ["o0", "o1"], "def": ["d0", "d1"]}
    p = read("predictions").toPandas()
    pairs = p.groupby("game_id").p_model.sum()
    assert (abs(pairs - 1) < 1e-9).all()  # simetría: p(A) + p(B) = 1
