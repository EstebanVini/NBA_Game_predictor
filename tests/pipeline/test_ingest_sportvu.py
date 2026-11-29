import json

from pipeline.bronze.ingest_sportvu import ingest_sportvu
from pipeline.common.paths import table_path
from pipeline.common.spark_session import get_spark


def test_ingest_sportvu(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_ROOT", str(tmp_path / "data"))
    monkeypatch.setenv("SPARK_MASTER_URL", "local[*]")
    pos = [[-1, -1, 47.0, 25.0, 5.5], [1610612737, 2544, 40.1, 20.2, 0.0], [1610612738, 201939, 50.0, 30.0, 0.0]]
    ev = {"gameid": "0021500001", "gamedate": "2015-10-27", "eventId": "7", "visitor": {}, "home": {},
          "moments": [[1, 1000, 720.0, 24.0, None, pos], [1, 1040, 719.9, None, None, pos]]}
    src = tmp_path / "in"
    src.mkdir()
    (src / "0021500001.jsonl").write_text(json.dumps(ev) + "\n")

    spark = get_spark("test_ingest_sportvu")
    for _ in range(2):  # la segunda corrida no debe duplicar
        ingest_sportvu(spark, str(src))
    df = spark.read.format("delta").load(table_path("bronze", "tracking"))
    assert df.count() == 6
    assert dict(df.dtypes) == {"game_id": "string", "event_id": "int", "period": "int", "ts_ms": "bigint", "game_clock": "double",
                               "shot_clock": "double", "team_id": "bigint", "player_id": "bigint", "x": "double", "y": "double", "z": "double"}
    assert df.filter("team_id = -1").count() == 2 and df.filter("shot_clock is null").count() == 3
    log = spark.read.format("delta").load(table_path("bronze", "ingestion_log")).filter("source = 'sportvu'")
    assert [r["rows"] for r in log.collect()] == [6, 6]  # una fila de log por corrida
