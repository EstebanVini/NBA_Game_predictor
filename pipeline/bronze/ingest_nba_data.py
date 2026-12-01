"""nba_data: CSV por temporada -> bronze/pbp y bronze/shots (partición season).

La temporada y el tipo salen del nombre del archivo: nbastats_2015.csv, nbastats_po_2015.csv, shotdetail_2015.csv...
"""
from pyspark.sql import functions as F

from pipeline.bronze.ingestion_log import write_bronze
from pipeline.common.paths import uri
from pipeline.common.schemas import PBP, SHOTS, season_from_year, typed
from pipeline.common.spark_session import get_spark

TABLES = {"pbp": ("nbastats", PBP), "shots": ("shotdetail", SHOTS)}


def main() -> None:
    spark = get_spark("ingest_nba_data")
    for table, (prefix, types) in TABLES.items():
        raw = spark.read.csv(uri("raw", "nba_data", f"{prefix}_*.csv"), header=True, inferSchema=False)
        f = F.input_file_name()
        df = (typed(raw, types)
              .withColumn("source_file", f)
              .withColumn("season", season_from_year(F.regexp_extract(f, r"_(\d{4})\.csv$", 1)))
              .withColumn("season_type", F.when(f.contains("_po_"), "Playoffs").otherwise("Regular Season")))
        write_bronze(df, table, "season", f"nba_data_{table}")


if __name__ == "__main__":
    main()
