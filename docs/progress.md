# Bitácora de avances

## Fase 0 — Entorno

### Estimación del tamaño de SportVU descomprimido (2026-11-23)
Fuente: `linouk23/NBA-Player-Movements`, carpeta `data/2016.NBA.Raw.SportVU.Game.Logs` → **636 archivos `.7z`**, **3.79 GB comprimidos** en total.

Muestra: 10 partidos repartidos en la temporada (uno de cada 63 del índice), descomprimidos con `py7zr`.

| Medida | Valor |
|---|---|
| Comprimido (10 partidos) | 60.8 MB |
| Descomprimido (10 partidos) | 1026.2 MB |
| Razón de compresión | 16.9× |
| Promedio por partido | 102.6 MB (rango 87–112 MB) |
| Extrapolación × 631 partidos | **64.8 GB** |
| Extrapolación × 636 archivos | 65.3 GB |
| Estimación por razón sobre 3.79 GB | 63.9 GB |

**Conclusión:** ~64 GB descomprimidos, muy por encima del mínimo de 15 GB. No hace falta el plan B (§10).

Reproducir: índice en `data/raw/sportvu_index.txt` (`gh api repos/linouk23/NBA-Player-Movements/contents/data/2016.NBA.Raw.SportVU.Game.Logs`), muestra en `data/raw/sportvu_sample/` y `data/raw/sportvu_sample_json/`.

## Fase 1 — Ingesta bronze

### Descargas crudas (`python -m pipeline.bronze.download`)
| Carpeta | Contenido | Tamaño |
|---|---|---|
| `data/raw/nba_data` | 116 CSV: pbp `nbastats[_po]_1996..2024`, tiros `shotdetail[_po]_1996..2024` | 3.9 GB |
| `data/raw/sportvu` | 636 `.7z` (≈64 GB descomprimidos) | 3.6 GB |
| `data/raw/kaggle` | `nba.sqlite` + `csv/` (game, team, play_by_play, …) | 4.4 GB |

`nba_data` no trae pbp v2 para 2025-26 (`nbastats_2025` no existe; solo `nbastatsv3_2025`). Fuera del rango del plan.

### Preprocesado SportVU (`python -m pipeline.bronze.preprocess_sportvu ... 4`)
632 de 636 `.7z` → `data/raw/sportvu_jsonl/` (61 GB, un evento por línea), 1952 s con 4 procesos, pico 1.3 GB RSS por proceso.
Excluidos por el origen: 4 `.7z` vacíos de 32 bytes (01.14.2016 CHI@PHI, CLE@SAS, DET@MEM; 01.23.2016 UTA@WAS) y `0021500659` (466 eventos sin momentos) → **631 partidos** en `bronze/tracking`.

### Tablas bronze (`data/lakehouse/bronze/`)
| Tabla | Filas | Delta en disco | Crudo leído (ingestion_log) | Tiempo |
|---|---|---|---|---|
| games | 65 642 (56 `game_id` duplicados eliminados de 65 698) | 313 MB | 20.3 MB (1 CSV) | 138 s |
| pbp | 16 699 012 (29 temporadas) | 427 MB | 2.90 GB (58 CSV) | — |
| shots | 6 094 438 (29 temporadas) | 62 MB | 1.20 GB (58 CSV) | — |
| tracking | 1 447 272 436 (631 partidos) | 25 GB | 64.43 GB (631 JSONL) | 2012 s |
| ingestion_log | 748 (una por archivo) | 272 KB | — | — |

**Total crudo procesado: 68.5 GB** (≥ 15 GB). `du -sh data/raw` = 73 GB (incluye `.7z`, Kaggle y muestras).
