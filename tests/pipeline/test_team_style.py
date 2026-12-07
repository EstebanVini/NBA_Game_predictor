"""team_style sobre un silver sintético: 4 grupos de estilo en 2015-16 + una temporada sin tracking."""
import random

import pytest

from pipeline.silver.team_style import SIDES

FEATURES = [c for side in SIDES.values() for c in side[0]]
TRACKING = [c for side in SIDES.values() for c in side[1]]


@pytest.fixture
def spark(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("SPARK_MASTER_URL", "local[2]")
    from pipeline.common.paths import table_path
    from pipeline.common.spark_session import get_spark
    s = get_spark("test_team_style")
    s.conf.set("spark.sql.shuffle.partitions", 4)  # datos mínimos: 200 particiones solo agregan tiempo
    rnd = random.Random(0)
    tg, trk = [], []
    for i in range(160):
        season, group = ("2015-16" if i < 140 else "2016-17"), i % 4
        row = {c: 1.0 + group * (j % 3) + rnd.gauss(0, 0.2) for j, c in enumerate(FEATURES)}
        tg.append((f"g{i // 2}", 1610612737 + i % 30, season, row))
        if season == "2015-16":
            trk.append((f"g{i // 2}", 1610612737 + i % 30, *[group + rnd.gauss(0, 0.2) for _ in TRACKING]))
    tg[-1][3]["rim_fga_rate"] = None  # sin tiros -> sin estilo ofensivo, pero la fila se conserva
    rows = [(g, t, s_, None, *[r[c] for c in FEATURES]) for g, t, s_, r in tg]
    save = lambda df, layer, t: df.write.format("delta").mode("overwrite").save(table_path(layer, t))
    save(s.createDataFrame(rows, "game_id string, team_id bigint, season string, game_date date, "
                                 + ", ".join(f"{c} double" for c in FEATURES)), "silver", "team_game")
    save(s.createDataFrame(trk, "game_id string, team_id bigint, " + ", ".join(f"{c} double" for c in TRACKING)),
         "silver", "tracking_team_game")
    save(s.createDataFrame([("2015-16", 1610612737, "ATL", 1610612738, "BOS")],
                           "season string, team_id_home bigint, team_abbreviation_home string, "
                           "team_id_away bigint, team_abbreviation_away string"), "bronze", "games")
    return s


def test_team_style(spark):
    from pyspark.sql import functions as F
    from pipeline.common.paths import table_path
    from pipeline.silver import team_style
    team_style.main()
    read = lambda t: spark.read.format("delta").load(table_path("silver", t))
    st = read("team_style")
    assert st.count() == st.select("game_id", "team_id").distinct().count() == 160  # una fila por equipo-partido

    cat = read("style_catalog").collect()
    for side in SIDES:
        k = sum(r.side == side for r in cat)
        assert 4 <= k <= 8 and 0 <= cat[0].cv_accuracy <= 1
        total = sum(F.col(f"{side}_style_{i}_prob") for i in range(k))
        sums = [r.s for r in st.where(F.col(f"{side}_style_label").isNotNull()).select(total.alias("s")).collect()]
        assert len(sums) == {"off": 159, "def": 160}[side] and all(s == pytest.approx(1.0) for s in sums)
    assert st.where(F.col("off_style_label").isNull()).count() == 1
