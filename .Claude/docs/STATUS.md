# STATUS — punto de reanudación

> Actualizar después de CADA tarea. Si la sesión se corta, otra debe poder continuar leyendo solo este archivo y `DEV_PLAN.md`.

## Actual
- **Fase:** 1 — Ingesta bronze (en Dataproc)
- **Tarea:** 1.2/1.3/1.5/1.6 con código listo y probado en local; falta correrlos en el clúster.
- **Estado:** en curso

## Último paso terminado
2026-12-01: alcance recortado (PLAN §1, §8: F6 fuera, F7 = API + página, F8 entregables académicos). Ingestas bronze escritas desde cero para GCS: `ingest_games`, `ingest_nba_data` (pbp + shots), `ingest_sportvu`, `ingestion_log.write_bronze`, `common/schemas.py`. Probadas con fixtures y con la temporada 2015-16 real de nba_data (568,411 eventos, 207,893 tiros, 1,230 partidos, sin nulos por casteo). Antes: Código adaptado a Dataproc (`paths.uri`, `get_spark`, `pipeline/gcp.py`, `make gcp-submit`).

## Siguiente paso exacto
1. Usuario: cadena de descarga/preprocesado en `nba-spark-m` hasta `TODO_LISTO` (crudos + JSONL en `gs://elbucketdelaclasedeesteban/nba/raw/`).
2. En el master (rama `claude/awesome-edison-6oehnd`): `make gcp-smoke`, luego `make gcp-ingest`.
3. Validar encabezado real de Kaggle `csv/game.csv` contra `schemas.GAMES` (el fixture de la prueba lo supone).
4. Reportar filas/tamaños por tabla en `docs/progress.md` → criterios F1 → revisión ponytail → `phases/fase-1.md`.

## Archivos tocados (tarea en curso)
- pipeline/common/schemas.py, pipeline/bronze/{ingest_games,ingest_nba_data,ingest_sportvu,ingestion_log}.py, tests/pipeline/test_bronze.py, Makefile (`gcp-ingest`).
- Las versiones locales sin commitear del usuario (ingest_* de la sesión anterior) quedan reemplazadas por estas.

## Pruebas
| Prueba | Estado | Comando |
|---|---|---|
| tests/pipeline (7) | pasan | `make test` (o venv py3.11 + JARs de Delta) |
| smoke vía `pipeline/gcp.py` desde zip | pasa en local | `make gcp-smoke` pendiente en el clúster |
| ingest_nba_data sobre 2015-16 real | pasa | manual, ver arriba |

## Decisiones
- Alcance 2026-12-01: sin extracción diaria ni infra permanente; app = FastAPI + una página HTML local; notebook + 5 gráficas + documento + presentación (F8). Caso de negocio: casino; referencia actual = Elo (sin momios reales).
- Bronze: CSV leídos como texto y casteo por nombre (`schemas.typed`); columna `source_file` para linaje; sin repartition al escribir.

- Spark pesado corre en Dataproc (GCP, ≤ 5 USD), lakehouse en `gs://elbucketdelaclasedeesteban/nba`; Docker local solo para pruebas. Detalle en `docs/progress.md` "Despliegue en Dataproc".
- Docker VM: 23 GB / 12 CPU. preprocess_sportvu ~1 GB RSS por proceso; usar 4 mientras corre Spark.
- Revisión de fase con la skill `ponytail:ponytail-review` sobre `git diff fase-<N-1>..HEAD` (ponytail no es subagente). Para F1: `git diff fase-0..HEAD`.
- Docs de seguimiento en `.Claude/docs/` (C mayúscula). Docs del proyecto en `docs/`.
- Todo Spark/pytest corre en Docker (`nba-spark`: Python 3.11 + Java 17, base bookworm); el host tiene Python 3.14 / Java 25.
- En el contenedor `spark`, `SPARK_MASTER_URL` apunta al clúster: pruebas con `tmp_path` usan `local[*]`; los jobs reales escriben en `/data` (compartido).
- SportVU ≈ 64.8 GB descomprimido → no hace falta el plan B.
- Cada fase termina con `git tag fase-N`.

## Problemas abiertos
- `make gcp-smoke` aún no se ha corrido en el clúster real (falta validar Delta vía `spark.jars.packages` y pyyaml en Dataproc 2.2).
- Cloud Shell del usuario sin espacio en `$HOME` (5 GB): `gcloud compute ssh` falla; usar el botón SSH de la consola.
- Token Kaggle KGAT (Bearer) en `.env`: nunca imprimirlo ni commitearlo.
- Docker Desktop debe estar arriba (`systemctl --user start docker-desktop`); el usuario no está en el grupo `docker`.
- Fecha de entrega real del proyecto pendiente (PLAN.md §11).
