# STATUS — punto de reanudación

> Actualizar después de CADA tarea. Si la sesión se corta, otra debe poder continuar leyendo solo este archivo y `DEV_PLAN.md`.

## Actual
- **Fase:** 1 — Ingesta bronze
- **Tarea:** ingest_sportvu corriendo en clúster (log en scratchpad). Preprocesado completo: 632 .jsonl, 61 GB. Código 1.2/1.3/1.5/1.6 commiteado (ce79f27), `make ingest` agregado.
- **Estado:** en curso

## Último paso terminado
Código de las 4 ingestas + ingestion_log con pruebas unitarias en verde (7/7). La corrida previa de games había quedado sin `_delta_log`: se borró bronze/games e ingestion_log y se relanzó.

## Resultados corridas reales
| Tabla | Filas | Delta en disco | Crudo leído |
|---|---|---|---|
| bronze/games | 65 642 (56 dup. eliminados de 65 698), 77 temporadas | 313 MB | 20 MB |
| bronze/pbp | 16 699 012, 29 temporadas | 427 MB | 2.9 GB (58 CSV) |
| bronze/shots | 6 094 438, 29 temporadas | 62 MB | 1.2 GB (58 CSV) |

Preprocesado SportVU: OK 632 / 636 en 1952 s, pico 1.3 GB RSS por proceso. Los 4 fallidos (01.14.2016 CHI@PHI, CLE@SAS, DET@MEM; 01.23.2016 UTA@WAS) son .7z vacíos de 32 bytes en el repo de origen.

## Siguiente paso exacto
Al terminar ingest_sportvu (si falla, relanzar: sobrescribe): `make test-data K=bronze`, tamaños por tabla en `docs/progress.md`, revisión ponytail de F1, `phases/fase-1.md`, tag.
Si el preprocesado se corta: borrar `data/raw/sportvu_jsonl/*.jsonl.tmp` y `.tmp_*`, relanzar (salta los hechos).

## Archivos tocados (tarea en curso)
- Makefile (target ingest)

## Pruebas
| Prueba | Estado | Comando |
|---|---|---|
| tests/pipeline/test_spark_session.py (2) | pasan | `make test` |
| smoke CSV→Delta en clúster | pasa | `make smoke` |
| tests/pipeline/test_preprocess_sportvu.py (1) | pasa | `make test` |
| tests/pipeline/test_download.py (1) | pasa | `make test` |
| tests/pipeline/test_bronze.py (2 unit) | pasan | `make test` |
| tests/pipeline/test_ingest_sportvu.py (1) | pasa | `make test` |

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
