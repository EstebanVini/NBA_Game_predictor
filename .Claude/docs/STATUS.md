# STATUS — punto de reanudación

> Actualizar después de CADA tarea. Si la sesión se corta, otra debe poder continuar leyendo solo este archivo y `DEV_PLAN.md`.

## Actual
- **Fase:** 1 — Ingesta bronze
- **Tarea:** 1.2+1.3+1.6 (data-engineer, en curso) ∥ 1.5 código + prueba unitaria (data-engineer, en curso; sin corrida real) ∥ preprocesado completo SportVU (principal, en curso). 1.1 y 1.4 completas.
- **Estado:** en curso

## Último paso terminado
Código adaptado a Dataproc (`paths.uri`, `get_spark` sin master fijo, `pipeline/gcp.py`, `make gcp-submit`/`gcp-smoke`); 6 pruebas pasan (venv py3.11 + Delta local). Antes: 1.1 descargas completas (nba_data 116 CSV 3.9 GB, SportVU 636 .7z 3.6 GB, Kaggle 4.4 GB). Docker VM subida a 23 GB / 12 CPU por el usuario. mlflow detenido hasta F5.

## Siguiente paso exacto
**Ahora en GCP:** el usuario descarga crudos y preprocesa SportVU por SSH en `nba-spark-m` → `gs://elbucketdelaclasedeesteban/nba/raw/`. Luego `make gcp-smoke`. Los ingest 1.2/1.3/1.5/1.6 (sin commitear, en la máquina del usuario) deben usar `uri()`/`table_path()` para rutas de Spark y correrse con `make gcp-submit JOB=...`. Antes: Al terminar: revisar/commit 1.2/1.3/1.6. Preprocesado: `docker compose run --rm --no-deps spark python -m pipeline.bronze.preprocess_sportvu /data/raw/sportvu /data/raw/sportvu_jsonl 4` (idempotente; si se corta, borrar `data/raw/sportvu_jsonl/.tmp_*` y relanzar). Luego 1.5 ingest_sportvu (data-engineer), target `make ingest`, criterios.

## Archivos tocados (tarea en curso)
- pipeline/common/schemas.py, pipeline/bronze/ingest_{games,pbp,shots}.py, pipeline/bronze/ingestion_log.py, tests/pipeline/test_bronze.py, pipeline/bronze/ingest_sportvu.py, tests/pipeline/test_ingest_sportvu.py

## Pruebas
| Prueba | Estado | Comando |
|---|---|---|
| tests/pipeline/test_spark_session.py (2) | pasan | `make test` |
| smoke CSV→Delta en clúster | pasa | `make smoke` |
| tests/pipeline/test_preprocess_sportvu.py (1) | pasa | `make test` |
| tests/pipeline/test_download.py (1) | pasa | `make test` |

## Decisiones
- Spark pesado corre en Dataproc (GCP, ≤ 5 USD), lakehouse en `gs://elbucketdelaclasedeesteban/nba`; Docker local solo para pruebas. Detalle en `docs/progress.md` "Despliegue en Dataproc".
- Docker VM: 23 GB / 12 CPU. preprocess_sportvu ~1 GB RSS por proceso; usar 4 mientras corre Spark.
- Revisión de fase con la skill `ponytail:ponytail-review` sobre `git diff fase-<N-1>..HEAD` (ponytail no es subagente). Para F1: `git diff fase-0..HEAD`.
- Docs de seguimiento en `.Claude/docs/` (C mayúscula). Docs del proyecto en `docs/`.
- Todo Spark/pytest corre en Docker (`nba-spark`: Python 3.11 + Java 17, base bookworm); el host tiene Python 3.14 / Java 25.
- En el contenedor `spark`, `SPARK_MASTER_URL` apunta al clúster: pruebas con `tmp_path` usan `local[*]`; los jobs reales escriben en `/data` (compartido).
- MLflow con backend sqlite `data/mlflow.db`, artefactos en `data/mlflow/`.
- SportVU ≈ 64.8 GB descomprimido → no hace falta el plan B.
- Cada fase termina con `git tag fase-N`.

## Problemas abiertos
- `make gcp-smoke` aún no se ha corrido en el clúster real (falta validar Delta vía `spark.jars.packages` y pyyaml en Dataproc 2.2).
- Cloud Shell del usuario sin espacio en `$HOME` (5 GB): `gcloud compute ssh` falla; usar el botón SSH de la consola.
- Token Kaggle KGAT (Bearer) en `.env`: nunca imprimirlo ni commitearlo.
- Docker Desktop debe estar arriba (`systemctl --user start docker-desktop`); el usuario no está en el grupo `docker`.
- Fecha de entrega real del proyecto pendiente (PLAN.md §11).
