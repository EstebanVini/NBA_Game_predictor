# STATUS — punto de reanudación

> Actualizar después de CADA tarea. Si la sesión se corta, otra debe poder continuar leyendo solo este archivo y `DEV_PLAN.md`.

## Actual
- **Fase:** 0 — Entorno
- **Tarea:** 0.1 — Estructura, `pyproject.toml`, `Makefile`, `.gitignore`
- **Estado:** pendiente

## Último paso terminado
Paso 3: plan aprobado y guardado (`DEV_PLAN.md`, `STATUS.md`, `CLAUDE.md`).

## Siguiente paso exacto
Tarea 0.1: crear carpetas de §6 que se usan en Fase 0, `pyproject.toml`, `Makefile` (targets §12), `.gitignore` con `data/`. Probar con `git check-ignore data/x`.

## Archivos tocados (tarea en curso)
- (ninguno)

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
