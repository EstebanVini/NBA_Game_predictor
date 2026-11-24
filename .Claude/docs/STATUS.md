# STATUS — punto de reanudación

> Actualizar después de CADA tarea. Si la sesión se corta, otra debe poder continuar leyendo solo este archivo y `DEV_PLAN.md`.

## Actual
- **Fase:** 1 — Ingesta bronze
- **Tarea:** 1.1 (data-engineer: download.py + descargas) en curso; 1.4 completa
- **Estado:** en curso

## Último paso terminado
Usuario confirmó Fase 1. py7zr en la imagen. Token Kaggle en `.env` (KAGGLE_API, ignorado por git) cargado en el servicio spark con env_file.

## Siguiente paso exacto
Esperar 1.1 y 1.4; luego 1.3+1.6 (data-engineer), 1.5 tras 1.4 y descarga SportVU, 1.2 con datos de Kaggle (el agente de 1.1 también descarga Kaggle).

## Archivos tocados (tarea en curso)
- pipeline/bronze/download.py, pipeline/bronze/preprocess_sportvu.py, tests/pipeline/test_bronze.py

## Pruebas
| Prueba | Estado | Comando |
|---|---|---|
| tests/pipeline/test_spark_session.py (2) | pasan | `make test` |
| smoke CSV→Delta en clúster | pasa | `make smoke` |
| tests/pipeline/test_preprocess_sportvu.py (1) | pasa | `make test` |

## Decisiones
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
- La VM de Docker Desktop tiene 7.4 GB de RAM (12 CPU) y los workers piden 2×8 GB. preprocess_sportvu usa 3 procesos (~1 GB c/u). Pedir al usuario más memoria para Docker.
