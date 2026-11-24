# STATUS — punto de reanudación

> Actualizar después de CADA tarea. Si la sesión se corta, otra debe poder continuar leyendo solo este archivo y `DEV_PLAN.md`.

## Actual
- **Fase:** 0 — Entorno → **completa** (tag `fase-0`). Esperando confirmación del usuario para Fase 1.
- **Tarea:** —
- **Estado:** completa

## Último paso terminado
Fase 0 cerrada: criterios verificados, revisión ponytail aplicada, `.Claude/docs/phases/fase-0.md` escrito, casillas marcadas.

## Siguiente paso exacto
Con la confirmación del usuario: iniciar Fase 1, tarea 1.1 (`pipeline/bronze/download.py`, data-engineer). Antes pedir `~/.kaggle/kaggle.json` y confirmar que Docker Desktop está arriba (`docker compose ps`).

## Archivos tocados (tarea en curso)
- (ninguno)

## Pruebas
| Prueba | Estado | Comando |
|---|---|---|
| tests/pipeline/test_spark_session.py (2) | pasan | `make test` |
| smoke CSV→Delta en clúster | pasa | `make smoke` |

## Decisiones
- Revisión de fase con la skill `ponytail:ponytail-review` sobre `git diff fase-<N-1>..HEAD` (ponytail no es subagente). Para F1: `git diff fase-0..HEAD`.
- Docs de seguimiento en `.Claude/docs/` (C mayúscula). Docs del proyecto en `docs/`.
- Todo Spark/pytest corre en Docker (`nba-spark`: Python 3.11 + Java 17, base bookworm); el host tiene Python 3.14 / Java 25.
- En el contenedor `spark`, `SPARK_MASTER_URL` apunta al clúster: pruebas con `tmp_path` usan `local[*]`; los jobs reales escriben en `/data` (compartido).
- MLflow con backend sqlite `data/mlflow.db`, artefactos en `data/mlflow/`.
- SportVU ≈ 64.8 GB descomprimido → no hace falta el plan B.
- Cada fase termina con `git tag fase-N`.

## Problemas abiertos
- F1 necesita credenciales de Kaggle (`~/.kaggle/kaggle.json`).
- Docker Desktop debe estar arriba (`systemctl --user start docker-desktop`); el usuario no está en el grupo `docker`.
- Fecha de entrega real del proyecto pendiente (PLAN.md §11).
