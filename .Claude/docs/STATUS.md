# STATUS — punto de reanudación

> Actualizar después de CADA tarea. Si la sesión se corta, otra debe poder continuar leyendo solo este archivo y `DEV_PLAN.md`.

## Actual
- **Fase:** 0 — Entorno
- **Tarea:** 0.2 (docker-expert) ∥ 0.3 (data-engineer) ∥ 0.5 (principal)
- **Estado:** en curso

## Último paso terminado
Tarea 0.3: get_spark, paths, settings.yaml; `docker compose run --rm spark pytest tests/pipeline/test_spark_session.py` → 2 passed. 0.1 y 0.5 también listas.

## Siguiente paso exacto
Esperar a 0.2 (docker-expert), revisar y commitear; luego 0.4 smoke (`make setup && make smoke`).

## Archivos tocados (tarea en curso)
- docker-compose.yml, docker/spark.Dockerfile, pipeline/common/*, conf/settings.yaml, docs/progress.md

## Pruebas
| Prueba | Estado | Comando |
|---|---|---|
| tests/pipeline/test_spark_session.py (2) | pasan | `make test` |

## Decisiones
- Revisión de fase con la skill `ponytail:ponytail-review` sobre `git diff fase-<N-1>..HEAD` (ponytail no es subagente).
- Docs de seguimiento en `.Claude/docs/` (C mayúscula). Docs del proyecto en `docs/`.
- Todo Spark/pytest corre en Docker (Python 3.11 + Java 17); el host tiene Python 3.14 / Java 25.
- Cada fase termina con `git tag fase-N`.

## Problemas abiertos
- F1 necesita credenciales de Kaggle (`~/.kaggle/kaggle.json`).
- Fecha de entrega real del proyecto pendiente (PLAN.md §11).
- En el contenedor `spark`, SPARK_MASTER_URL apunta al clúster: rutas locales (tmp_path) solo funcionan con `local[*]`; los jobs reales escriben en /data (compartido).
