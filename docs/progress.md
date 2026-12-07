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

### Despliegue en Dataproc (2026-12-01) — cambio respecto al plan
**Problema:** el clúster Docker local se quedó sin disco con el JSONL de SportVU (~65 GB) y era lento. **Alternativa adoptada:** los mismos jobs corren en Dataproc (GCP, us-central1) con el lakehouse en `gs://elbucketdelaclasedeesteban/nba`. Docker local se mantiene para pruebas (`make test`). Presupuesto: ≤ 5 USD.

Clúster (se crea por sesión; `--max-idle`/`--max-age` lo borran solo, los datos viven en GCS):
```bash
gcloud dataproc clusters create nba-spark --region=us-central1 --zone=us-central1-a \
  --image-version=2.2-debian12 --public-ip-address \
  --master-machine-type=e2-standard-4 --master-boot-disk-size=200GB \
  --num-workers=2 --worker-machine-type=e2-standard-4 --worker-boot-disk-size=100GB \
  --num-secondary-workers=2 --secondary-worker-type=spot \
  --optional-components=JUPYTER --enable-component-gateway \
  --max-idle=30m --max-age=6h --scopes=https://www.googleapis.com/auth/cloud-platform
```
Imagen 2.2 = Spark 3.5 (desde 2.2 los nodos nacen sin IP pública: sin `--public-ip-address` no hay internet para descargas ni para `spark.jars.packages`) + Python 3.11 (igual que `nba-spark`). Descargas y preprocesado de SportVU se hacen por SSH en el master y se suben a `gs://…/nba/raw/` (lo hecho por SSH no cuenta como job: subir `--max-idle` mientras tanto).

Jobs: `make gcp-submit JOB=pipeline.bronze.ingest_games [ARGS=...]` (prueba: `make gcp-smoke`). Empaqueta `pipeline/` + `conf/` en `build/code.zip`, trae Delta 3.2.1 con `spark.jars.packages` y `pipeline/gcp.py` fija `DATA_ROOT=gs://…` en el driver. En código Spark, las rutas salen de `paths.uri()` / `table_path()` (strings); `data_root()` (Path) es solo para scripts locales en Python puro.

### Recorte de alcance (2026-12-01) — cambio respecto al plan
Los lineamientos del curso piden una recomendación de negocio (documento, ≥ 5 gráficas, arquitectura, costo vs. beneficio, notebook, presentación de 15 min) y dejan fuera el pipeline productivo y la infraestructura permanente. Por eso:
- **Fuera:** Fase 6 completa (extractor diario de stats.nba.com, MERGE incremental, cron/Airflow, Streaming, reentrenamiento), homelab, `/admin/reload`, prueba de carga y MLflow. Quedan como "siguientes pasos".
- **Reducido:** Fase 7 = FastAPI (`/predict`, `/teams`, `/health`) + una página HTML de consulta, corriendo local en la demo.
- **Nuevo:** Fase 8 (notebook, gráficas, documento, presentación) y `ml/business_case.py` (pérdida simulada del casino con momios de Elo vs. del modelo).
- Caso de negocio hipotético: casa de apuestas que fija momios; la "referencia actual" es el modelo Elo.

### Ingesta bronze en Dataproc (`make gcp-ingest`, 2026-12-07)
| Tabla | Filas | Archivos de origen | Crudo leído | Tiempo aprox. |
|---|---|---|---|---|
| `bronze/games` | 65,698 | 1 (Kaggle `csv/game.csv`) | 0.02 GB | ~1 min |
| `bronze/pbp` | 16,699,012 | 58 (29 temporadas × regular/playoffs) | 2.90 GB | ~3 min (pbp + shots) |
| `bronze/shots` | 6,094,438 | 58 | 1.20 GB | (mismo job) |
| `bronze/tracking` | 1,447,272,436 | 631 de 632 JSONL (uno sin filas, ver reporte de calidad) | 64.43 GB | (inició 14:43; ver `gcloud dataproc jobs describe`) |

El esquema supuesto para Kaggle `game.csv` coincidió con el archivo real (el job castea por nombre y habría fallado si faltara una columna).

Total en disco de `lakehouse/bronze/` (Delta/Parquet comprimido): **23.06 GB**. Crudos procesados: **77.0 GB** (nba_data 4.09 + kaggle 4.66 + JSONL de SportVU 64.43 + `.7z` 3.79). Requisito de ≥ 15 GB cumplido.

Durante `ingest_sportvu`, Google reclamó un worker *spot* (`Lost executor ... Exit status: 143`): Spark reintentó las tareas en otro nodo y el job terminó bien. Delta solo registra archivos de tareas confirmadas, así que no hay duplicados. Riesgo documentado: con workers spot un job largo puede tardar más, pero no corrompe datos.

### Calidad de bronze (`pipeline.common.quality`, 2026-12-07)
- `bronze/games`: 65,698 filas, 65,642 `game_id` distintos → **56 duplicados**: partidos All-Star repetidos con `season_type` `All Star` y `All-Star`. Se resuelven en `silver/games` (F2).
- `bronze/tracking`: 631 partidos. `0021500659.jsonl` (1.2 MB) no tiene momentos; además 4 `.7z` vacíos en el origen (636 → 632 → 631).

## Fase 2 — Silver

### Validación local con la temporada 2015-16 real (antes de correr en Dataproc)
| Métrica (promedio por equipo-partido) | `silver/team_game` | Oficial 2015-16 |
|---|---|---|
| Puntos | 102.6 | 102.7 |
| Proporción de triples (`fg3a_rate`) | 28.4 % | 28.5 % |
| % de triples | 35.3 % | 35.4 % |
| Rebotes ofensivos | 10.4 | 10.4 |
| % rebote ofensivo | 23.6 % | ~23 % |
| Victorias del local | 59.0 % | 59 % |

- Partidos inválidos: 7 de 1,230 (0.57 %), todos `marcador_vs_eventos` por 1 punto. `team_game` = 2,446 filas = 2 × 1,223 válidos.
- Primera versión contaba rebotes de equipo (bola muerta entre tiros libres) → % rebote ofensivo de 31.5 %. Corregido: solo rebotes de jugador.
- Tracking (1 partido real, 0021500492): velocidad media 5.8–6.0 pies/s. Defensor más cercano: con el segundo registrado del tiro salía 8.6–10 pies; el registro va ~2-3 s atrasado. Buscando en los 4 s previos el momento con el balón en manos del tirador (~1 pie), sale 4.6–5.3 pies (mediana 4.0), en línea con lo típico de la NBA.
- `silver/games` sale del play-by-play (1996-97 a 2024-25); Kaggle no cubre las últimas temporadas y queda como validación independiente del marcador.

### Silver en Dataproc (2026-12-07)
| Tabla | Filas | Nota |
|---|---|---|
| `silver/games` | 36,668 | 1996-97 a 2024-25, temporada regular + playoffs; 0 `game_id` duplicados |
| `silver/data_quality_issues` | 107 | `marcador_vs_eventos` 102, `marcador_vs_kaggle` 5 |
| `silver/team_game` | 73,122 | = 2 × 36,561 válidos; 0 partidos sin 2 filas; 0 `off_rtg` nulos |
| `silver/tracking_team_game` | 1,262 | = 2 × 631 partidos con SportVU |

- **Partidos inválidos: 107 de 36,668 (0.29 %)**, bajo el umbral de 2 %. Por temporada: ≤ 3 hasta 2007-08, 8–18 por temporada de 2008-09 a 2016-17, 1 en 2022-23. Casi todos son `marcador_vs_eventos`: el PBP de esos años omite algún evento con puntos. Se excluyen de `team_game`.
- **Bug encontrado en la 1ª corrida:** `team_game` salió con 78,072 filas (4,950 de más). En 1996-2002 parte de los eventos de Charlotte trae el `team_id` 1610612740 (la franquicia que pasó a Nueva Orleans): aparecía un tercer equipo en el partido y el cruce equipo-rival multiplicaba filas. Arreglo: `pbp.on_game_teams` reasigna cualquier `team_id` ajeno al partido al local o visitante según el lado de la descripción.
- **Memoria del driver:** `games_clean` se atoró con "Failed to allocate a page ... try again" (broadcast automático armado en el driver, master e2-standard-4). Se desactivó el broadcast automático; solo se difunde lo marcado con `F.broadcast`.


## Fase 3 — Estilos (Dataproc, 2026-12-07)
KMeans k = 4 ofensiva (silhouette 0.165) y k = 4 defensa (0.196); clasificador solo-PBP: **85.1 %** / **90.0 %** (CV 5 pliegues, ≥ 70 % ✓). `silver/team_style` 73,122 filas, 0 sin probabilidades. Detalle en `docs/styles.md`.

## Fases 4-5 — Gold y modelo (Dataproc, 2026-12-07)
`gold/matchups` 73,122 = 2 × 36,561 válidos ✓ · `latest_team_features` 30 equipos. Regresión logística, regParam = 0.1 (log loss de validación 0.6326).

| Prueba 2022-23 a 2024-25 (7,878 filas) | accuracy | log loss | Brier | AUC | ECE |
|---|---|---|---|---|---|
| Modelo | 0.6461 | 0.6231 | 0.2170 | 0.7082 | 0.0134 |
| Sin estilos (ablación) | 0.6438 | 0.6231 | 0.2171 | 0.7078 | 0.0104 |
| Elo | 0.6403 | 0.6354 | 0.2222 | 0.6971 | 0.0439 |
| Siempre local | 0.5575 | 0.6902 | 0.2485 | 0.5539 | 0.0422 |

Caso casino (margen 5 %, 1 unidad por apuesta): momios Elo vs. apostador con modelo → −682 u (−20.4 %, 3,343 apuestas); momios del modelo vs. apostador con Elo → +138 u (+4.4 %, 3,129 apuestas). Los estilos no mejoran la log loss (ablación): aportan explicación, no precisión.

**2026-12-07: API y página web descartadas** (decisión del usuario; código en el historial de git, commit a62d524). Recortes por tiempo (siguientes pasos): sin SHAP, sin calibración isotónica, sin GBT, sin ajuste de inicio de temporada en ventanas, sin Dockerfile de la API.
