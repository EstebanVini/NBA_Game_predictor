# STATUS — punto de reanudación

> Actualizar después de CADA tarea. Si la sesión se corta, otra debe poder continuar leyendo solo este archivo y `DEV_PLAN.md`.

## Actual
- **Fase:** 1 — Ingesta bronze
- **Tarea:** cierre de fase
- **Estado:** completa, esperando aprobación del usuario para pasar a Fase 2 (y `git tag fase-1`)

## Último paso terminado
2026-12-07: `make gcp-ingest` y `pipeline.common.quality` en Dataproc. games 65,698 (56 `game_id` duplicados, All-Star) · pbp 16,699,012 · shots 6,094,438 · tracking 1,447,272,436 (631 partidos). Bronze 23.06 GB; crudos 77 GB. Reporte en `.Claude/docs/phases/fase-1.md`. PR: EstebanVini/NBA_Game_predictor#1.

## Siguiente paso exacto
Con la aprobación: `git tag fase-1` y empezar Fase 2 (silver): `games_clean.py` (temporada regular + playoffs, sin duplicados, `home_win`), validación de marcador PBP vs games, `team_game.py`, `tracking_team_game.py`, `quality.py`.

## Archivos tocados (tarea en curso)
- pipeline/common/schemas.py, pipeline/bronze/{ingest_games,ingest_nba_data,ingest_sportvu,ingestion_log}.py, tests/pipeline/test_bronze.py, Makefile (`gcp-ingest`).
- Las versiones locales sin commitear del usuario (ingest_* de la sesión anterior) quedan reemplazadas por estas.

## Pruebas
| Prueba | Estado | Comando |
|---|---|---|
| tests/pipeline (7) | pasan | `make test` (o venv py3.11 + JARs de Delta) |
| smoke en Dataproc (YARN + GCS + Delta 3.2.1) | pasa (2026-12-07) | `make gcp-smoke` |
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
- Cloud Shell del usuario sin espacio en `$HOME` (5 GB): `gcloud compute ssh` falla; usar el botón SSH de la consola.
- Token Kaggle KGAT (Bearer) en `.env`: nunca imprimirlo ni commitearlo.
- Docker Desktop debe estar arriba (`systemctl --user start docker-desktop`); el usuario no está en el grupo `docker`.
- Fecha de entrega real del proyecto pendiente (PLAN.md §11).
