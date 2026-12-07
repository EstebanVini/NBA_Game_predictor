"""Job de prueba: CSV → Delta → lectura. Corre igual en Docker (/data) y en Dataproc (gs://)."""
from pipeline.common.paths import table_path, uri
from pipeline.common.spark_session import get_spark

rows = [(1610612738, "BOS"), (1610612752, "NYK")]
schema = "team_id BIGINT, abbreviation STRING"

spark = get_spark("smoke")
csv = uri("raw", "smoke_csv")  # Spark escribe el CSV: funciona con disco local y con GCS
spark.createDataFrame(rows, schema).write.mode("overwrite").csv(csv, header=True)
delta = table_path("bronze", "smoke")
spark.read.csv(csv, header=True, schema=schema).write.format("delta").mode("overwrite").save(delta)
got = sorted(tuple(r) for r in spark.read.format("delta").load(delta).collect())
assert got == rows, got
print(f"SMOKE OK: {len(got)} filas en {delta} (master={spark.sparkContext.master})")
