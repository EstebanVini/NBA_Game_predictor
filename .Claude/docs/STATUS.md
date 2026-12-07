# STATUS — punto de reanudación

> Actualizar después de CADA tarea. Si la sesión se corta, otra debe poder continuar leyendo solo este archivo y `DEV_PLAN.md`.

## Actual
- **Fase:** 3–8 (sprint para presentar 2026-12-07 19:00)
- **Tarea:** estilos, gold, modelo, API, notebook, documento y guion hechos; resultados en progress.md.
- **Estado:** falta ejecutar notebook en Dataproc, probar página en laptop, costo real de Facturación en documento.md

## Último paso terminado
2026-12-07: Fase 1 aprobada (tag `fase-1` local; el proxy de la sesión no deja subir tags). Fase 2: `pipeline/silver/{pbp,games_clean,team_game,tracking_team_game}.py`, `quality.silver()`, `docs/data_dictionary.md`, `make gcp-silver`. 10 pruebas pasan. Validación local en `docs/progress.md` (Fase 2).
2026-12-07: API y página web descartadas por el usuario (código en historial, a62d524); README de navegación para el profesor.
2026-12-07: Fase 2 aprobada, en main (PR #1), tag `fase-2` local.
2026-12-07: 1ª corrida en Dataproc: team_game 78,072 filas (4,950 de más, 1,080 off_rtg nulo). Causa: en 1996-2002 parte de los eventos de Charlotte trae el team_id 1610612740 (tercer equipo en el partido). Arreglo: `pbp.on_game_teams` reasigna al local/visitante por lado de la descripción (games_clean y team_game). Re-corrido: team_game 73,122 = 2 × 36,561 válidos, 0 off_rtg nulos, inválidos 0.29 %. `games_clean` se atoró por memoria del driver (broadcast automático) → desactivado en `spark_session.py`.

## Siguiente paso exacto
1. Usuario: notebook (`jupyter nbconvert --execute`), API local, capturas, costo de Facturación → `docs/documento.md`.
2. Después de presentar: revisión ponytail y `phases/fase-3..8.md`.

## Archivos tocados (tarea en curso)
- pipeline/silver/*.py, pipeline/common/quality.py, tests/pipeline/test_silver.py, docs/data_dictionary.md, Makefile (`gcp-silver`).

## Pruebas
| Prueba | Estado | Comando |
|---|---|---|
| tests/pipeline (10) | pasan | `make test` (o venv py3.11 + JARs de Delta) |
| smoke en Dataproc (YARN + GCS + Delta 3.2.1) | pasa (2026-12-07) | `make gcp-smoke` |
| ingest_nba_data sobre 2015-16 real | pasa | manual, ver arriba |
| tests/pipeline/test_silver.py (2) | pasan | `make test` |
| silver sobre 2015-16 real (local) | métricas = oficiales | manual, ver progress.md |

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
