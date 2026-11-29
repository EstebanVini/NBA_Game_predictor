"""bronze/shots: shotdetail_*.csv -> Delta particionado por season."""
import time

from pipeline.bronze.ingest_pbp import ingest_nba_data
from pipeline.common.schemas import SHOTS
from pipeline.common.spark_session import get_spark

if __name__ == "__main__":
    t = time.time()
    ingest_nba_data(get_spark("ingest_shots"), "shotdetail", SHOTS, "shots")
    print(f"ingest_shots: {time.time() - t:.0f}s")
