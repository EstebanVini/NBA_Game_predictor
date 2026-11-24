from pipeline.common.paths import table_path
from pipeline.common.spark_session import get_spark


def test_table_path_respeta_data_root(tmp_path, monkeypatch):
    assert table_path("bronze", "games") == "/data/lakehouse/bronze/games"
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    assert table_path("bronze", "games") == f"{tmp_path}/lakehouse/bronze/games"


def test_delta_roundtrip(tmp_path, monkeypatch):
    # tmp_path es local al contenedor: los workers del clúster no lo ven.
    monkeypatch.setenv("SPARK_MASTER_URL", "local[*]")
    spark = get_spark("test")
    path = str(tmp_path / "t")
    spark.createDataFrame([(1, "a"), (2, "b")], ["id", "v"]).write.format("delta").save(path)
    assert sorted(spark.read.format("delta").load(path).collect()) == [(1, "a"), (2, "b")]
