# STATUS — punto de reanudación

> Actualizar después de CADA tarea. Si la sesión se corta, otra debe poder continuar leyendo solo este archivo y `DEV_PLAN.md`.

## Actual
- **Fase:** 0 — Entorno
- **Tarea:** 0.2 (docker-expert) ∥ 0.3 (data-engineer) ∥ 0.5 (principal)
- **Estado:** en curso

## Último paso terminado
Tarea 0.1: `pyproject.toml`, `Makefile`, `.gitignore`, carpetas base. `git check-ignore data/x` OK.

## Siguiente paso exacto
0.2 docker-compose + imagen spark; 0.3 spark_session/paths/settings; 0.5 medir SportVU. Luego 0.4 smoke.

## Archivos tocados (tarea en curso)
- docker-compose.yml, docker/spark.Dockerfile, pipeline/common/*, conf/settings.yaml, docs/progress.md

## Pruebas
| Prueba | Estado | Comando |
|---|---|---|
| (aún no hay) | — | `make test` |

## Decisiones
- Revisión de fase con la skill `ponytail:ponytail-review` sobre `git diff fase-<N-1>..HEAD` (ponytail no es subagente).
- Docs de seguimiento en `.Claude/docs/` (C mayúscula). Docs del proyecto en `docs/`.
- Todo Spark/pytest corre en Docker (Python 3.11 + Java 17); el host tiene Python 3.14 / Java 25.
- Cada fase termina con `git tag fase-N`.

## Problemas abiertos
- F1 necesita credenciales de Kaggle (`~/.kaggle/kaggle.json`).
- Fecha de entrega real del proyecto pendiente (PLAN.md §11).
