# Fase 1 — Ingesta bronze (completa salvo aprobación, 2026-12-07)

## Qué se construyó
Ingesta de las tres fuentes históricas a tablas Delta en `gs://elbucketdelaclasedeesteban/nba/lakehouse/bronze/`, ejecutada en Dataproc 2.2 (Spark 3.5, YARN). A mitad de la fase el pipeline se movió de Docker local a GCP porque el disco local no alcanzó para el JSONL de SportVU (~65 GB); Docker queda para pruebas. También se recortó el alcance del proyecto (PLAN §1 y §8) a los lineamientos del curso.

## Archivos
| Archivo | Para qué |
|---|---|
| `pipeline/bronze/download.py` | Descarga reproducible (nba_data, SportVU, Kaggle); genera el índice de SportVU desde la API de GitHub si falta |
| `pipeline/bronze/preprocess_sportvu.py` | `.7z` → JSONL (un evento por línea), `multiprocessing`, idempotente |
| `pipeline/bronze/ingest_games.py` | Kaggle `csv/game.csv` → `bronze/games` (partición `season`) |
| `pipeline/bronze/ingest_nba_data.py` | CSV por temporada → `bronze/pbp` y `bronze/shots` (temporada y tipo desde el nombre del archivo) |
| `pipeline/bronze/ingest_sportvu.py` | JSONL → `explode(moments)` → `explode(positions)` → `bronze/tracking` (partición `game_id`) |
| `pipeline/bronze/ingestion_log.py` | `write_bronze`: escritura idempotente + `bronze/ingestion_log` (filas y bytes por archivo) |
| `pipeline/common/schemas.py` | Tipos por nombre de columna; `typed()` (minúsculas, cast, `game_id` de 10 caracteres) |
| `pipeline/common/quality.py` | Reporte de calidad de bronze (conteos, unicidad de `game_id`, JSONL sin filas) |
| `pipeline/common/paths.py` | `uri()` para rutas `gs://`; settings legibles desde el zip de `--py-files` |
| `pipeline/common/spark_session.py` | Sin master forzado (YARN en Dataproc) |
| `pipeline/gcp.py` | Entrada de jobs en Dataproc: fija `DATA_ROOT` y corre el módulo |
| `Makefile` | `gcp-submit`, `gcp-smoke`, `gcp-ingest` |
| `tests/pipeline/test_bronze.py` | Ingesta completa y reporte de calidad sobre fixtures con líneas reales de cada fuente |

## Cómo se usa
```bash
# en el master del clúster (ver docs/progress.md "Despliegue en Dataproc")
make gcp-smoke
make gcp-ingest
make gcp-submit JOB=pipeline.common.quality
```

## Resultados
| Tabla | Filas | Origen |
|---|---|---|
| `bronze/games` | 65,698 (65,642 `game_id` distintos) | 1 archivo, 0.02 GB |
| `bronze/pbp` | 16,699,012 | 58 archivos, 2.90 GB |
| `bronze/shots` | 6,094,438 | 58 archivos, 1.20 GB |
| `bronze/tracking` | 1,447,272,436 (631 partidos) | 631 de 632 JSONL, 64.43 GB |

- Bronze en disco: **23.06 GB**. Crudos procesados: **77.0 GB** (≥ 15 GB ✓).
- `make gcp-smoke` → `SMOKE OK ... (master=yarn)`.
- Pruebas: 8 pasan (`tests/pipeline`), más la ingesta de la temporada 2015-16 real de nba_data en local (568,411 eventos, 1,230 partidos, sin nulos por casteo).

## Criterios de aceptación
| Criterio | Estado |
|---|---|
| Todas las tablas bronze existen y se pueden leer | ✓ (`pipeline.common.quality` las cuenta todas) |
| `docs/progress.md` con filas/tamaño por tabla y crudo total ≥ 15 GB | ✓ |
| `bronze/games`: `game_id` único | ✗ en bronze → **se cumple en silver** (ver desviaciones) |

## Revisión ponytail
La skill `ponytail:ponytail-review` no está disponible en esta sesión (nube); se revisó a mano `git diff 0c2ae4b..HEAD` contra las 13 directivas:
- Servicio `mlflow` en `docker-compose.yml` y en `make setup`: fuera de alcance tras el recorte → eliminado.
- Comentario de `WORKERS` en `preprocess_sportvu.py` atado a Docker Desktop → generalizado.
- `ingest_pbp.py` + `ingest_shots.py` del plan → un solo `ingest_nba_data.py` (mismo formato de origen, menos archivos).
- `repartition` antes de escribir → eliminado (cada archivo de origen ya es una temporada o un partido; evita barajar 1.4 mil millones de filas).
- Sin abstracciones de más; cada lógica no trivial (casteo por nombre, explode de SportVU, log idempotente, archivos sin filas) tiene prueba.

## Desviaciones del plan
- **Despliegue:** Dataproc + GCS en lugar del clúster Docker local (disco insuficiente). Documentado en `docs/progress.md`.
- **Duplicados en Kaggle:** 56 `game_id` repetidos; en las 10 filas mostradas son todos partidos All-Star (`003…`) con la misma fila etiquetada `All Star` y `All-Star`. Bronze conserva el dato crudo; la unicidad pasa a ser criterio de `silver/games`, que ya filtra a temporada regular + playoffs y quita duplicados (F2).
- **SportVU:** 632 JSONL; `0021500659.jsonl` (1.2 MB) no trae momentos → 631 partidos con tracking. Además, 4 `.7z` vacíos en el repo de origen. Se documenta como limitación de los datos.
- **Worker spot reclamado** durante `ingest_sportvu` (`Exit 143`): Spark reintentó las tareas y el job terminó bien; Delta solo confirma archivos de tareas exitosas.

## Pendientes / notas
- El clúster se crea por sesión (`--max-age=6h`); el lakehouse persiste en GCS.
- Siguiente: Fase 2 (silver) sobre bronze en GCS.
