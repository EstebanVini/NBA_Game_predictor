"""Escritura de tablas bronze + registro en bronze/ingestion_log (filas y bytes por archivo de origen)."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.common.paths import table_path


def write_bronze(df: DataFrame, table: str, partition: str, source: str) -> None:
    """Sobrescribe bronze/<table> (idempotente) y reemplaza las filas de `source` en el log.

    `df` debe traer la columna `source_file` (input_file_name()).
    """
    spark = df.sparkSession
    path = table_path("bronze", table)
    # Sin repartition: cada archivo de origen es una temporada (o un partido en SportVU), así que cada tarea
    # escribe en pocas particiones y se evita barajar ~1.5 mil millones de filas de tracking.
    df.write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").partitionBy(partition).save(path)

    # Conteo desde la tabla ya escrita: Parquet columnar, solo lee source_file.
    per_file = spark.read.format("delta").load(path).groupBy("source_file").count().collect()
    conf = spark._jsc.hadoopConfiguration()
    Path = spark._jvm.org.apache.hadoop.fs.Path

    def size(f: str) -> int:
        p = Path(f)
        return p.getFileSystem(conf).getFileStatus(p).getLen()

    rows = [(source, r["source_file"], r["count"], size(r["source_file"])) for r in per_file]
    log = spark.createDataFrame(rows, "source STRING, file STRING, rows BIGINT, bytes BIGINT") \
        .withColumn("ingested_at", F.current_timestamp())
    log.write.format("delta").mode("overwrite").option("replaceWhere", f"source = '{source}'") \
        .save(table_path("bronze", "ingestion_log"))
    print(f"bronze/{table}: {sum(r[2] for r in rows):,} filas de {len(rows)} archivos "
          f"({sum(r[3] for r in rows) / 1e9:.2f} GB crudos)")
