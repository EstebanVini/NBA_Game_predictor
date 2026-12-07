"""SparkSession con Delta.

Local: los JARs de Delta vienen en la imagen Docker y SPARK_MASTER_URL apunta al clúster.
Dataproc: los JARs llegan con spark.jars.packages (ver `make gcp-submit`) y el master (YARN) lo fija spark-submit.
"""
import os

from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # El driver de Dataproc (master e2-standard-4) se quedaba sin memoria armando broadcasts automáticos
        # ("Failed to allocate a page ... try again" sin fin). Solo se difunde lo marcado con F.broadcast.
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
    )
    # Sin SPARK_MASTER_URL manda spark-submit (YARN en Dataproc; local[*] si se corre con python).
    if url := os.environ.get("SPARK_MASTER_URL"):
        builder = builder.master(url)
    return builder.getOrCreate()
