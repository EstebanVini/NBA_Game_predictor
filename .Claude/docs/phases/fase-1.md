# Fase 1 — Ingesta bronze (completa, 2026-11-29)

## Qué se construyó
Descarga reproducible e idempotente de las tres fuentes crudas, conversión de SportVU (.7z con un JSON gigante por partido) a JSON Lines en paralelo, y cinco tablas Delta en `data/lakehouse/bronze/` con esquema explícito y registro de filas/bytes por archivo.

## Archivos creados
| Archivo | Para qué |
|---|---|
| `pipeline/bronze/download.py` | nba_data (índice `list_data.txt`, 116 tar.xz → CSV), SportVU (636 .7z por tamaño), Kaggle (zip, token KGAT o usuario/key). Escritura `.part` + rename |
| `pipeline/bronze/preprocess_sportvu.py` | .7z → `<game_id>.jsonl`, un evento por línea; `multiprocessing.Pool` (4, `maxtasksperchild=1`); salta los hechos; registra y sigue ante archivos corruptos |
| `pipeline/common/schemas.py` | Esquemas explícitos `GAMES`, `PBP`, `SHOTS` |
| `pipeline/bronze/ingest_games.py` | `game.csv` → `bronze/games` (season, `game_id` lpad 10, dedupe por menos nulos), partición `season` |
| `pipeline/bronze/ingest_pbp.py` | `ingest_nba_data` compartido: `nbastats[_po]_*` → `bronze/pbp` (season y season_type desde el nombre) |
| `pipeline/bronze/ingest_shots.py` | `shotdetail[_po]_*` → `bronze/shots` con el mismo helper |
| `pipeline/bronze/ingest_sportvu.py` | JSONL → explode moments → explode posiciones → `bronze/tracking`, partición `game_id` |
| `pipeline/bronze/ingestion_log.py` | `log_ingest`: una fila por archivo (`source, file, rows, bytes, ingested_at`), append |
| `tests/pipeline/test_{download,preprocess_sportvu,bronze,ingest_sportvu}.py` | Unitarias (5) + datos reales (2) |
| `Makefile` | target `ingest` (descarga → preprocesado → 4 ingestas) |

## Cómo se usa
```bash
make ingest                  # fase completa (cada paso es idempotente/sobrescribe)
make test                    # unitarias
make test-data K=bronze      # tablas legibles + game_id único
docker compose run --rm spark python -m pipeline.bronze.ingest_sportvu   # un paso suelto
```

## Resultados
| Tabla | Filas | Delta en disco | Crudo leído | Tiempo |
|---|---|---|---|---|
| games | 65 642 (56 duplicados de `game_id` eliminados) | 313 MB | 20.3 MB | 138 s |
| pbp | 16 699 012 (29 temporadas) | 427 MB | 2.90 GB (58 CSV) | — |
| shots | 6 094 438 (29 temporadas) | 62 MB | 1.20 GB (58 CSV) | — |
| tracking | 1 447 272 436 (631 partidos) | 25 GB | 64.43 GB (631 JSONL) | 2012 s |
| ingestion_log | 748 | 272 KB | — | — |

Total crudo procesado **68.5 GB** (≥ 15 GB). Preprocesado SportVU: 632/636 en 1952 s, pico 1.3 GB RSS por proceso.

### Criterios de aceptación
```
$ make test-data K=bronze
tests/pipeline/test_bronze.py ..        # test_bronze_tables_readable, test_games_game_id_unique
2 passed, 7 deselected in 56.83s
$ make test
7 passed, 2 deselected in 36.35s
$ grep -c "Total crudo procesado: 68.5 GB" docs/progress.md
1
```
- Las 5 tablas bronze existen y se leen ✔
- `docs/progress.md` con filas, tamaño por tabla y total crudo ≥ 15 GB ✔
- `bronze/games`: `count == countDistinct(game_id)` ✔

## Revisión ponytail (`git diff fase-0..HEAD`)
- `test_bronze.py`: quitado el `try/except pytest.skip` provisional para tracking.
- `ingest_games.py`: condición muerta `not in ("season_id",)`.
- `ingest_sportvu.py`: solo acepta directorio (el modo glob no tenía llamadores).
- `preprocess_sportvu.py`: `WORKERS = 4` y comentario actualizado; el Makefile ya no pasa los argumentos por defecto.
- Se conservó el mini-DSL de `schemas.py` (`StructType.fromDDL` no existe en PySpark 3.5).

## Desviaciones del plan
- 631 partidos en tracking, no 636: 4 `.7z` del origen pesan 32 bytes (vacíos: 01.14.2016 CHI@PHI, CLE@SAS, DET@MEM; 01.23.2016 UTA@WAS) y `0021500659` trae 466 eventos sin momentos.
- `bronze/tracking` no deduplica momentos (§4.1 lo asigna a silver, tarea 2.4).
- Los tiempos de pbp/shots no quedaron registrados (salida tapada por la barra de progreso).

## Pendientes / notas
- `ingestion_log` es append: cada reingesta agrega filas; filtrar por `ingested_at` máximo si se necesita el último estado.
- `ingest_sportvu` es un solo job de sobrescritura (~34 min); si falla se repite completo (`# ponytail:` en el código).
- `nba_data` no tiene pbp v2 de 2025-26; F6 lo cubrirá con nba_api.
