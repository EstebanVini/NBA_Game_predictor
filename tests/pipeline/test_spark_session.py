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


def test_uri_conserva_gs(monkeypatch):
    monkeypatch.setenv("DATA_ROOT", "gs://bucket/nba/")
    assert table_path("bronze", "games") == "gs://bucket/nba/lakehouse/bronze/games"


def test_gcp_desde_zip(tmp_path):
    # Como en Dataproc: el código viaja en un zip (--py-files) y gcp.py fija DATA_ROOT.
    import subprocess, sys
    zp = tmp_path / "code.zip"  # mismo comando que `make gcp-submit`
    subprocess.run([sys.executable, "-m", "zipfile", "-c", str(zp), "pipeline", "conf"], check=True)
    code = "from pipeline.common.paths import table_path; print(table_path('gold', 'x'))"
    (tmp_path / "probe.py").write_text(code)
    out = subprocess.run(
        [sys.executable, "pipeline/gcp.py", "gs://b/nba", "probe"],
        env={"PYTHONPATH": f"{zp}:{tmp_path}"}, capture_output=True, text=True, check=True,
    ).stdout
    assert out.strip() == "gs://b/nba/lakehouse/gold/x"
