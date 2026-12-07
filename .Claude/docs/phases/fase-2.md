# Fase 2 — Silver (completa salvo aprobación, 2026-12-07)

## Qué se construyó
Capa silver en `gs://elbucketdelaclasedeesteban/nba/lakehouse/silver/`, ejecutada en Dataproc: partidos limpios con validación de marcador, box score avanzado por equipo y partido, y métricas de tracking (2015-16). Reporte de calidad por capa y diccionario de datos.

## Archivos
| Archivo | Para qué |
|---|---|
| `pipeline/silver/pbp.py` | Eventos PBP limpios (dedupe, banderas de tiro/rebote/pérdida, puntos) y `on_game_teams` (team_id ajeno → equipo del partido) |
| `pipeline/silver/games_clean.py` | `silver/games` (equipos, marcador, fecha, `is_valid`, `home_win`) y `silver/data_quality_issues` |
| `pipeline/silver/team_game.py` | `silver/team_game`: conteos, posesiones, ritmo, ratings, tasas por zona y sus `opp_*` |
| `pipeline/silver/tracking_team_game.py` | `silver/tracking_team_game`: velocidad media y defensor más cercano al lanzamiento |
| `pipeline/common/quality.py` | `bronze()` y `silver()`; `ARGS=bronze|silver` |
| `pipeline/common/spark_session.py` | Broadcast automático desactivado (memoria del driver en Dataproc) |
| `docs/data_dictionary.md` | Bronze y silver, una fila por columna, advertencia de fuga |
| `Makefile` | `gcp-silver` |
| `tests/pipeline/test_silver.py` | Bronze hecho a mano con resultados calculados; diccionario vs. columnas reales |

## Cómo se usa
```bash
make gcp-silver                                    # en el master; o job por job:
make gcp-submit JOB=pipeline.silver.games_clean
make gcp-submit JOB=pipeline.silver.team_game
make gcp-submit JOB=pipeline.silver.tracking_team_game
make gcp-submit JOB=pipeline.common.quality ARGS=silver 2>&1 | grep "^QUALITY"
```

## Resultados
| Tabla | Filas |
|---|---|
| `silver/games` | 36,668 (36,561 válidos, 0 duplicados) |
| `silver/data_quality_issues` | 107 (`marcador_vs_eventos` 102, `marcador_vs_kaggle` 5) |
| `silver/team_game` | 73,122 = 2 × válidos |
| `silver/tracking_team_game` | 1,262 = 2 × 631 |

- Inválidos 0.29 %; por temporada en `docs/progress.md`.
- Validación local 2015-16 contra promedios oficiales: puntos 102.6 vs 102.7, `fg3a_rate` 28.4 % vs 28.5 %, % triples 35.3 vs 35.4, % rebote ofensivo 23.6 % vs ~23 %, victorias del local 59 %.
- Pruebas: 10 pasan.

## Criterios de aceptación
| Criterio | Estado |
|---|---|
| 2 filas de `team_game` por partido válido (datos reales) | ✓ `team_game_vs_valid = 0`, `games_without_2_rows = 0` (reporte de calidad en Dataproc, no prueba pytest: el lakehouse vive en GCS) |
| % inválidos en `docs/progress.md`, < 2 % | ✓ 0.29 % |
| Diccionario cubre cada tabla silver | ✓ `test_diccionario_cubre_silver` |

## Revisión ponytail
La skill `ponytail:ponytail-review` no está disponible en esta sesión; se revisó a mano `git diff fase-1..HEAD` contra las 13 directivas:
- Lógica de eventos compartida en `pbp.py` (una sola fuente para games_clean y team_game); el bug del tercer `team_id` se corrigió ahí (directiva 3), no en cada job.
- `tracking_team_game` sin pick-and-roll/drives/paint touches y ventana fija de 4 s: atajos marcados con `# ponytail:`.
- Sin abstracciones nuevas; cada lógica no trivial (rebote ofensivo, posesiones, tercer equipo, dedupe de momentos, momento de lanzamiento) cubierta por `test_silver`.
- Nada que borrar.

## Desviaciones del plan
- `test_team_game_two_rows_per_valid_game` sobre datos reales → reemplazado por la métrica `team_game_vs_valid` del reporte de calidad (Spark y datos en Dataproc).
- `silver/games` se construye desde el PBP, no desde Kaggle (Kaggle no cubre las últimas temporadas); Kaggle valida el marcador.
- Solo rebotes de jugador (como el box score oficial).
- Defensor más cercano medido en el momento del lanzamiento (balón más cerca del tirador en los 4 s previos), porque el registro de tiros va ~2-3 s atrasado.

## Pendientes / notas
- Siguiente: Fase 3 (estilos de juego).
