# Diccionario de datos

Lakehouse Delta en `gs://elbucketdelaclasedeesteban/nba/lakehouse/` (local: `data/lakehouse/`). Llaves (PLAN §3.2): `game_id` (string de 10 caracteres), `team_id` (int64), `game_date` (date).

> **Fuga de datos (PLAN §3.1):** todas las columnas de `silver/team_game` y `silver/tracking_team_game` describen el **mismo** partido (incluido el resultado). En gold solo pueden usarse como promedios móviles de partidos **anteriores** (`rowsBetween(-N, -1)`).

## Bronze (crudo, tipado)

| Tabla | Grano | Partición | Origen | Columnas |
|---|---|---|---|---|
| `bronze/games` | partido (Kaggle) | `season` | `raw/kaggle/csv/game.csv` | Todas las de Kaggle en minúsculas; tipadas: `game_id`, `season_id`, `season_type`, `team_id_home`, `team_id_away`, `pts_home`, `pts_away`, `wl_home`, `game_date`. Más `season`, `source_file`. Tiene 56 `game_id` duplicados (All-Star). |
| `bronze/pbp` | evento | `season` | `raw/nba_data/nbastats[_po]_YYYY.csv` | Todas las de stats.nba.com en minúsculas; tipadas las de `schemas.PBP`. Más `season`, `season_type`, `source_file`. `score` = `"VISITANTE - LOCAL"`. |
| `bronze/shots` | tiro | `season` | `raw/nba_data/shotdetail[_po]_YYYY.csv` | Tipadas las de `schemas.SHOTS`; `game_date` texto `yyyyMMdd`. Más `season`, `season_type`, `source_file`. |
| `bronze/tracking` | momento × entidad | `game_id` | `raw/sportvu_jsonl/*.jsonl` | `game_id`, `game_date`, `event_id`, `period`, `ts_ms`, `game_clock` (s restantes del periodo), `shot_clock`, `team_id` (-1 = balón), `player_id`, `x`, `y`, `z` (pies; cancha 94 × 50), `source_file`. Momentos repetidos entre eventos. |
| `bronze/ingestion_log` | archivo de origen | — | escritura de cada ingesta | `source`, `file`, `rows`, `bytes`, `ingested_at` |

## Silver

### `silver/games` — partido (partición `season`)
Construida desde el play-by-play (cubre 1996-97 a 2024-25); Kaggle solo valida el marcador.

| Columna | Tipo | Descripción |
|---|---|---|
| `game_id` | string | Llave del partido |
| `season` | string | `"2015-16"` |
| `season_type` | string | `Regular Season` o `Playoffs` |
| `game_date` | date | Fecha (de `bronze/shots`) |
| `team_id_home` | bigint | Local: equipo que más aparece en la descripción local del PBP |
| `team_id_away` | bigint | Visitante |
| `pts_home` | int | Puntos finales del local según `score` del PBP |
| `pts_away` | int | Puntos finales del visitante según `score` |
| `ev_pts_home` | bigint | Puntos del local sumados evento por evento (control) |
| `ev_pts_away` | bigint | Ídem visitante |
| `kaggle_pts_home` | int | Puntos del local en Kaggle (null si Kaggle no tiene el partido) |
| `kaggle_pts_away` | int | Ídem visitante |
| `is_valid` | boolean | Sin ningún problema de `silver/data_quality_issues` |
| `home_win` | boolean | `pts_home > pts_away` (etiqueta; no es variable de entrada) |

### `silver/data_quality_issues` — partido × problema

| Columna | Tipo | Descripción |
|---|---|---|
| `game_id` | string | Partido |
| `season` | string | Temporada |
| `issue` | string | `sin_equipos`, `sin_marcador`, `sin_fecha`, `empate`, `marcador_vs_eventos`, `marcador_vs_kaggle` |
| `detail` | string | Marcadores PBP, suma de eventos y Kaggle |

### `silver/team_game` — equipo × partido válido (partición `season`)
Exactamente 2 filas por partido con `is_valid`. Solo rebotes de jugador (como el box score oficial).

| Columna | Tipo | Descripción |
|---|---|---|
| `game_id` | string | Partido |
| `team_id` | bigint | Equipo |
| `opp_team_id` | bigint | Rival |
| `game_date` | date | Fecha |
| `season` | string | Temporada |
| `season_type` | string | Regular o playoffs |
| `is_home` | boolean | El equipo es local |
| `won` | boolean | Ganó (etiqueta) |
| `pts` | bigint | Puntos |
| `opp_pts` | bigint | Puntos del rival |
| `fga` | bigint | Tiros de campo intentados |
| `fgm` | bigint | Tiros de campo anotados |
| `fg3a` | bigint | Triples intentados |
| `fg3m` | bigint | Triples anotados |
| `fta` | bigint | Tiros libres intentados |
| `ftm` | bigint | Tiros libres anotados |
| `tov` | bigint | Pérdidas (incluye las de equipo) |
| `ast` | bigint | Asistencias |
| `oreb` | bigint | Rebotes ofensivos (de jugador) |
| `dreb` | bigint | Rebotes defensivos (de jugador) |
| `periods` | int | Periodos jugados (4 + prórrogas) |
| `shots` | bigint | Tiros en `bronze/shots` (denominador de las tasas por zona) |
| `rim_fga` | bigint | Tiros en zona restringida |
| `rim_fgm` | bigint | Anotados en zona restringida |
| `mid_fga` | bigint | Tiros de media distancia |
| `corner3_fga` | bigint | Triples desde la esquina |
| `possessions` | double | `FGA − OREB + TOV + 0.44 × FTA` |
| `pace` | double | Posesiones por 48 minutos |
| `off_rtg` | double | Puntos por 100 posesiones |
| `def_rtg` | double | Puntos del rival por 100 posesiones del rival |
| `fg3a_rate` | double | `fg3a / fga` |
| `fg3_pct` | double | `fg3m / fg3a` |
| `rim_fga_rate` | double | `rim_fga / shots` |
| `rim_fg_pct` | double | `rim_fgm / rim_fga` |
| `midrange_fga_rate` | double | `mid_fga / shots` |
| `corner3_fga_rate` | double | `corner3_fga / shots` |
| `ftr` | double | `fta / fga` |
| `tov_rate` | double | `tov / possessions` |
| `oreb_rate` | double | `oreb / (oreb + opp_dreb)` |
| `dreb_rate` | double | `dreb / (dreb + opp_oreb)` |
| `ast_rate` | double | `ast / fgm` |
| `opp_pace` | double | Ritmo del rival |
| `opp_off_rtg` | double | Eficiencia ofensiva del rival |
| `opp_fg3a_rate` | double | Proporción de triples que permite |
| `opp_fg3_pct` | double | % de triples que permite |
| `opp_rim_fga_rate` | double | Proporción de tiros en la zona restringida que permite |
| `opp_rim_fg_pct` | double | % en la zona restringida que permite |
| `opp_midrange_fga_rate` | double | Proporción de media distancia que permite |
| `opp_corner3_fga_rate` | double | Proporción de triples de esquina que permite |
| `opp_ftr` | double | Tiros libres que concede por tiro de campo |
| `opp_tov_rate` | double | Pérdidas que fuerza por posesión |
| `opp_oreb_rate` | double | Rebote ofensivo que permite |
| `opp_dreb_rate` | double | Rebote defensivo del rival |
| `opp_ast_rate` | double | Asistencias que permite |

### `silver/tracking_team_game` — equipo × partido (solo 2015-16)

| Columna | Tipo | Descripción |
|---|---|---|
| `game_id` | string | Partido |
| `team_id` | bigint | Equipo |
| `opp_team_id` | bigint | Rival |
| `avg_speed` | double | Velocidad media de sus jugadores en cancha (pies/s), momentos deduplicados |
| `avg_closest_def_dist_on_shots` | double | Distancia media (pies) del defensor más cercano cuando el equipo lanza |
| `opp_avg_closest_def_dist` | double | Ídem cuando lanza el rival: qué tan encima defiende el equipo |

### `silver/team_style` — equipo × partido (partición `season`)
Estilo de juego del equipo en ese partido según el clasificador PBP→estilo (Fase 3). Describe el **mismo** partido: en gold solo como promedio de partidos anteriores. `K` = número de estilos elegido por silhouette (ver `silver/style_catalog`).

| Columna | Tipo | Descripción |
|---|---|---|
| `game_id` | string | Partido |
| `team_id` | bigint | Equipo |
| `season` | string | Temporada |
| `game_date` | date | Fecha |
| `off_style_<i>_prob` | double | Probabilidad del estilo ofensivo `i` (0 … K−1); suman 1 |
| `off_style_label` | string | Estilo ofensivo más probable (nombre de `style_catalog`) |
| `def_style_<i>_prob` | double | Ídem estilo defensivo |
| `def_style_label` | string | Estilo defensivo más probable |

Sin probabilidades (null) cuando falta alguna métrica PBP del partido (p. ej. sin tiros en `bronze/shots`).

### `silver/style_catalog` — estilo (uno por cluster y lado)

| Columna | Tipo | Descripción |
|---|---|---|
| `side` | string | `off` o `def` |
| `style` | int | Índice `i` del estilo |
| `label` | string | Nombre automático: las 2 métricas del centroide más alejadas del promedio |
| `team_games` | bigint | Equipo-partidos de 2015-16 en el cluster |
| `examples` | array<string> | 3 equipos con más partidos en el cluster |
| `center_z` | map<string,double> | Centroide en desviaciones estándar por métrica |
| `silhouette` | double | Silhouette del k elegido |
| `cv_accuracy` | double | Accuracy (CV 5 pliegues) del clasificador solo-PBP |
