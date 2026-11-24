FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
 && rm -rf /var/lib/apt/lists/* \
 && useradd -m -u 1000 spark

COPY pyproject.toml /tmp/pyproject.toml
RUN python - <<'PY' | xargs pip install --no-cache-dir
import tomllib
print(*[f"'{d}'" for d in tomllib.load(open("/tmp/pyproject.toml", "rb"))["project"]["dependencies"]])
PY

# JARs de Delta dentro de pyspark: sin descargas en cada run (ver conf Spark en pipeline/common)
RUN J=$(python -c "import pyspark,os;print(os.path.join(os.path.dirname(pyspark.__file__),'jars'))") \
 && M=https://repo1.maven.org/maven2/io/delta \
 && curl -fsSL -o $J/delta-spark_2.12-3.2.1.jar $M/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
 && curl -fsSL -o $J/delta-storage-3.2.1.jar $M/delta-storage/3.2.1/delta-storage-3.2.1.jar

ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark \
    SPARK_WORKER_DIR=/tmp/spark-work
USER 1000:1000
WORKDIR /opt/project
CMD ["bash"]
