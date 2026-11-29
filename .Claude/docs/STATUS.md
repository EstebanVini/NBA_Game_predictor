# STATUS — punto de reanudación

> Actualizar después de CADA tarea. Si la sesión se corta, otra debe poder continuar leyendo solo este archivo y `DEV_PLAN.md`.

## Actual
- **Fase:** 1 — Ingesta bronze
- **Tarea:** fase cerrada (tag `fase-1`); esperando confirmación del usuario para Fase 2.
- **Estado:** completa

## Último paso terminado
Ingesta completa (games 65 642, pbp 16.7 M, shots 6.1 M, tracking 1 447 M filas / 631 partidos; 68.5 GB crudos). Revisión ponytail aplicada. Reporte en `.Claude/docs/phases/fase-1.md`.

## Siguiente paso exacto
Tras confirmación: Fase 2, tarea 2.1 `pipeline/common/quality.py` (data-engineer). Antes, leer PLAN.md §7.2 y Fase 2.

## Archivos tocados (tarea en curso)
- ninguno

## Pruebas
| Prueba | Estado | Comando |
|---|---|---|
| tests/pipeline/test_spark_session.py (2) | pasan | `make test` |
| smoke CSV→Delta en clúster | pasa | `make smoke` |
| tests/pipeline/test_preprocess_sportvu.py (1) | pasa | `make test` |
| tests/pipeline/test_download.py (1) | pasa | `make test` |
| tests/pipeline/test_bronze.py (2 unit) | pasan | `make test` |
| tests/pipeline/test_ingest_sportvu.py (1) | pasa | `make test` |
| test_bronze_tables_readable, test_games_game_id_unique | pasan | `make test-data K=bronze` |

## Decisiones
- Docker VM: 23 GB / 12 CPU. preprocess_sportvu ~1 GB RSS por proceso; usar 4 mientras corre Spark.
- Revisión de fase con la skill `ponytail:ponytail-review` sobre `git diff fase-<N-1>..HEAD` (ponytail no es subagente). Para F1: `git diff fase-0..HEAD`.
- Docs de seguimiento en `.Claude/docs/` (C mayúscula). Docs del proyecto en `docs/`.
- Todo Spark/pytest corre en Docker (`nba-spark`: Python 3.11 + Java 17, base bookworm); el host tiene Python 3.14 / Java 25.
- En el contenedor `spark`, `SPARK_MASTER_URL` apunta al clúster: pruebas con `tmp_path` usan `local[*]`; los jobs reales escriben en `/data` (compartido).
- MLflow con backend sqlite `data/mlflow.db`, artefactos en `data/mlflow/`.
- SportVU ≈ 64.8 GB descomprimido → no hace falta el plan B.
- Cada fase termina con `git tag fase-N`.

## Problemas abiertos
- Token Kaggle KGAT (Bearer) en `.env`: nunca imprimirlo ni commitearlo.
- Docker Desktop debe estar arriba (`systemctl --user start docker-desktop`); el usuario no está en el grupo `docker`.
- Fecha de entrega real del proyecto pendiente (PLAN.md §11).
