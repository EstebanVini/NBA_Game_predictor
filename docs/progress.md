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
