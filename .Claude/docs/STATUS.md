# STATUS — punto de reanudación

> Actualizar después de CADA tarea. Si la sesión se corta, otra debe poder continuar leyendo solo este archivo y `DEV_PLAN.md`.

## Actual
- **Fase:** 2 — Silver
- **Tarea:** 2.4 tracking_team_game corriendo en contenedor `spark-run` (su shell lo mató Claude Code por poca RAM del host; el contenedor siguió). 2.1, 2.2, 2.3 completas.
- **Estado:** en curso

## Último paso terminado
- bronze/games completado con stats.nba.com LeagueGameLog (`download.py nba_gamelog`, 58 JSON) → 36 667 partidos 1996-97..2024-25 RS+PO.
- silver/games + data_quality_issues: 25 inválidos (0.07 %): 21 score_mismatch, 4 no_pbp; 5 not_in_games (2024-25).
- silver/team_game: 73 334 filas = 2 × 36 667 (209 s).
- Disco lleno por spill de Spark en capas de contenedor → borrado `data/raw/sportvu_jsonl` (61 GB, regenerable; autorizado por el usuario), Docker Desktop reiniciado, `SPARK_LOCAL_DIRS=/data/spark-tmp`.

## Siguiente paso exacto
1. Ver si terminó tracking_team_game: `docker ps` (contenedor spark-run) y `ls data/lakehouse/silver/tracking_team_game/_delta_log`. Si no hay commit Delta, relanzar SOLO con permiso del usuario (`docker compose run --rm spark python -m pipeline.silver.tracking_team_game`).
2. Verificar resolución de `game_clock` en un partido (el agente dijo ~1 s; sospecho que solo con reloj detenido) y corregir el comentario ponytail de `dedupe`.
3. `rm -rf data/spark-tmp/*` sin jobs corriendo. `make test`, `make test-data` (team_game 2 filas/partido, diccionario).
4. 2.5 `docs/data_dictionary.md`, % inválidos en progress.md, revisión ponytail (`git diff fase-1..HEAD`), `phases/fase-2.md`, tag.

## Archivos tocados (tarea en curso)
- pipeline/silver/tracking_team_game.py, tests/pipeline/test_tracking_team_game.py (sin commit, del agente data-engineer)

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
| tests/pipeline/test_silver.py (3 unit) | pasan | `make test` |
| test_tracking_team_game (1) | pasa (aislada) | `make test` |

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
- Host 30 GB RAM, VM Docker 23 GB: Claude Code mata shells en segundo plano si la RAM del host se agota. Cerrar apps pesadas durante jobs largos.
- data/raw/sportvu_jsonl borrado: `make ingest` lo regenera (33 min) si hay que reingerir tracking.
- Token Kaggle KGAT (Bearer) en `.env`: nunca imprimirlo ni commitearlo.
- Docker Desktop debe estar arriba (`systemctl --user start docker-desktop`); el usuario no está en el grupo `docker`.
- Fecha de entrega real del proyecto pendiente (PLAN.md §11).
