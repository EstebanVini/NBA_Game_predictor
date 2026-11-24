# Fase 0 — Entorno (completa, 2026-11-23)

## Qué se construyó
Entorno reproducible en Docker: imagen `nba-spark` (Python 3.11 + OpenJDK 17 + PySpark 3.5.3 + delta-spark 3.2.1 con JARs precargados), clúster Spark standalone (1 master + 2 workers de 4 cores / 8 GB), servidor MLflow, sesión de Spark con Delta, rutas del lakehouse desde `conf/settings.yaml`, job smoke y la medición del tamaño de SportVU.

## Archivos creados
| Archivo | Para qué |
|---|---|
| `pyproject.toml` | Dependencias (las instala el Dockerfile) y config de pytest (marca `data`) |
| `Makefile` | `setup`, `smoke`, `test`, `test-data` (los demás targets de §12 se agregan en su fase) |
| `.gitignore`, `.dockerignore` | `data/` fuera de git y del contexto de build |
| `docker/spark.Dockerfile` | Imagen de Spark/jobs/pytest; usuario uid 1000 |
| `docker-compose.yml` | `spark-master` (UI :8080), `spark-worker-1/2`, `spark` (jobs: `docker compose run --rm spark ...`), `mlflow` (:5000, sqlite en `data/mlflow.db`), `api` (profile `api`, Fase 7) |
| `conf/settings.yaml` | Raíz `/data`, rutas, temporadas, splits §3.1, ventanas 5/10/20 |
| `pipeline/common/paths.py` | `SETTINGS`, `data_root()` (respeta `DATA_ROOT`), `table_path(layer, table)` |
| `pipeline/common/spark_session.py` | `get_spark(app_name)`: Delta configurado; master de `SPARK_MASTER_URL` o `local[*]` |
| `pipeline/smoke.py` | CSV → Delta → lectura sobre el clúster |
| `tests/pipeline/test_spark_session.py` | `DATA_ROOT` y round-trip Delta |
| `docs/progress.md` | Estimación de SportVU |

## Cómo se usa
```bash
make setup        # build + clúster + mlflow
make smoke        # job de prueba en el clúster
make test         # pytest -m "not data"
make test-data K=bronze   # pruebas sobre datos reales (desde F1)
docker compose run --rm spark python -m pipeline.<modulo>   # cualquier job
```
```python
from pipeline.common.spark_session import get_spark
from pipeline.common.paths import table_path
spark = get_spark("mi_job")
df = spark.read.format("delta").load(table_path("bronze", "games"))
```

## Resultados
- `make setup && make smoke` → exit 0; `SMOKE OK: 2 filas en /data/lakehouse/bronze/smoke (master=spark://spark-master:7077)`.
- `make test` → `2 passed`.
- UI del master: 2 workers ALIVE.
- SportVU: 636 archivos, 3.79 GB comprimidos; muestra de 10 = 102.6 MB/partido → **~64.8 GB descomprimidos** (×631). No se necesita el plan B.
- Imagen `nba-spark`: 748 MB.

## Revisión ponytail
- `docker-compose.yml`: ruta absoluta de `spark-class` → `spark-class` (ya está en PATH). Aplicado.
- `Makefile`: target `down` no pedido → eliminado.
- `conf/settings.yaml` con valores aún sin uso: se conserva (lo pide la tarea).
- Tras los cambios: `make smoke` OK, `make test` 2 passed.

## Desviaciones del plan
- 0.4 (smoke) la escribí yo en vez de `data-engineer`: eran 16 líneas.
- Imagen base `python:3.11-slim-bookworm` (trixie ya no trae Java 17).
- MLflow usa backend sqlite (`data/mlflow.db`): la imagen actual rechaza el backend de archivos.
- Las pruebas que usan `tmp_path` fuerzan `local[*]`: los workers no ven el disco del contenedor `spark`; los jobs reales escriben en `/data` (compartido).

## Pendientes / notas
- Docker Desktop tuvo que arrancarse con `systemctl --user start docker-desktop`; el usuario no está en el grupo `docker`. Si se apaga, `make` falla con "failed to connect to the docker API".
- MLflow tarda ~15–20 s en responder después de arrancar.
- F1 requiere credenciales de Kaggle (`~/.kaggle/kaggle.json`).
