"""Job de prueba: CSV → Delta → lectura, sobre el clúster y el volumen compartido /data."""
from pipeline.common.paths import data_root, table_path
from pipeline.common.spark_session import get_spark

rows = [(1610612738, "BOS"), (1610612752, "NYK")]
csv = data_root() / "raw" / "smoke.csv"
csv.parent.mkdir(parents=True, exist_ok=True)
csv.write_text("team_id,abbreviation\n" + "".join(f"{i},{a}\n" for i, a in rows))

spark = get_spark("smoke")
delta = table_path("bronze", "smoke")
spark.read.csv(str(csv), header=True, schema="team_id BIGINT, abbreviation STRING") \
    .write.format("delta").mode("overwrite").save(delta)
got = sorted(tuple(r) for r in spark.read.format("delta").load(delta).collect())
assert got == rows, got
print(f"SMOKE OK: {len(got)} filas en {delta} (master={spark.sparkContext.master})")
