# PLAN.md — Predictor de partidos NBA (PySpark + FastAPI)

> Documento de referencia para el agente de IA (Claude Code) que implementa el proyecto.
> Léelo completo antes de escribir código. Trabaja **una fase a la vez**, en orden, y no avances
> a la siguiente hasta cumplir todos los **criterios de aceptación** de la fase actual.

---

## 0. Instrucciones para el agente

1. **Orden de trabajo:** Fase 0 → Fase 8 (la Fase 6 quedó fuera de alcance, ver §8). Cada fase tiene tareas (`- [ ]`) y criterios de aceptación. Marca las tareas como `- [x]` en este archivo al terminarlas.
2. **Antes de cada fase:** lee la sección completa de la fase, revisa qué existe ya en el repo y confirma que la fase anterior cumple sus criterios.
3. **Después de cada fase:** corre las pruebas (`make test`) y los checks de calidad de datos; reporta los números (filas, tamaño en disco, métricas) en `docs/progress.md`.
4. **Reglas que nunca se rompen** (ver §3): sin fuga de datos, `TEAM_ID` numérico como llave, Spark nunca en la ruta de consulta de la API.
5. **Si algo del plan no se puede cumplir** (una fuente no responde, un tamaño no alcanza, un endpoint cambió), detente, documenta el problema en `docs/progress.md` y propone una alternativa antes de improvisar.
6. **Idioma:** documentación y comentarios en español; nombres de código (variables, funciones, tablas, columnas, endpoints) en inglés `snake_case`.
7. **No subas datos a git.** Todo lo que esté bajo `data/` va en `.gitignore`.

---

## 1. Objetivo del proyecto

Construir un sistema que **prediga la probabilidad de victoria de cada equipo** en cualquier enfrentamiento de la NBA, usando **perfiles de estilo ofensivo y defensivo** calculados a partir de datos históricos masivos (≥ 15 GB) procesados con **Apache Spark (PySpark)**, y consultar las predicciones desde una **interfaz web sencilla sobre una API FastAPI**.

Contexto: proyecto final de la clase de **Análisis de Datos Masivos**. El uso de Spark es obligatorio y el dataset procesado debe pesar al menos 15 GB. Los lineamientos piden una recomendación de negocio sustentada (documento de 5 secciones, ≥ 5 gráficas, diagrama de arquitectura, costo vs. beneficio, notebook ejecutable y presentación de 15 min); un pipeline productivo e infraestructura permanente están **fuera de alcance**.

**Caso de negocio (hipotético):** una casa de apuestas (casino) pierde dinero porque fija momios con probabilidades de fuentes oficiales/públicas que no son precisas.
- **¿Qué?** Calcular probabilidades de victoria propias, más precisas que la referencia pública.
- **¿Para qué?** Fijar momios y límites de apuesta con menor riesgo de pérdida.
- **¿Cómo?** Lakehouse en Google Cloud (GCS + Dataproc/Spark), modelo sencillo y una app web de consulta.
- **¿A quién beneficia?** Al área de trading/riesgo del casino, que consulta la app antes de publicar momios.

La "referencia actual" se representa con el modelo Elo (probabilidad pública típica); no se usan momios reales del mercado.

### 1.1 Entregables

- Pipeline de datos en PySpark con arquitectura medallion (bronze → silver → gold) sobre Delta Lake.
- Perfiles de estilo por equipo: clusters definidos con tracking SportVU 2015-16 y aplicados al play-by-play de 1996 a la fecha.
- Modelo de predicción en formato simétrico (equipo A vs equipo B, `is_home` como variable).
- API FastAPI + una página web que, dados dos equipos y quién es local, muestra la probabilidad, el momio justo y los factores principales (SHAP).
- Notebook anexo ejecutable por otra persona (sobre una muestra, explicando cómo escala) con ≥ 5 gráficas de mensaje claro.
- Simulación del caso de negocio: pérdida esperada del casino al fijar momios con Elo vs. con el modelo.
- Documento (formato de 5 secciones de los lineamientos) y presentación de 15 min.

### 1.2 Criterios de éxito

| Métrica | Referencia (baseline) | Meta |
|---|---|---|
| Accuracy en temporadas de prueba (2023-2025) | "Siempre gana el local": ~58–60 % | ≥ 66 % |
| Log loss | Modelo solo con Elo | Menor que el modelo Elo |
| Aporte de variables de estilo | Modelo sin variables de estilo | Mejora medible en la ablación (o conclusión documentada si no mejora) |
| Beneficio simulado | Momios fijados con Elo | Menor pérdida esperada del casino con momios del modelo (temporadas de prueba) |
| Tamaño del dataset procesado | — | ≥ 15 GB (medido y documentado) |

---

## 2. Arquitectura

```mermaid
flowchart TD
    D[Dumps históricos<br/>Kaggle, nba_data, SportVU] -->|carga única al bucket| B
    subgraph L[Lakehouse Delta en GCS · jobs de PySpark en Dataproc]
        B[Bronze<br/>datos crudos] --> S[Silver<br/>equipo-partido y estilos]
        S --> G[Gold<br/>variables previas y duelos]
    end
    G -->|gold/matchups| T[Entrenamiento<br/>MLlib / LightGBM]
    G -->|gold/latest_team_features| C[Caché de variables<br/>último perfil por equipo]
    T -->|modelo versionado| A[API FastAPI<br/>sin Spark en la ruta de consulta]
    C -->|variables actuales| A
    A -->|probabilidad + momio + factores| U[Página web<br/>área de trading del casino]
```

**Principio clave:** Spark hace todo el trabajo pesado en lotes (carga histórica una sola vez; datos congelados al final de 2024-25). La API solo lee dos artefactos ya listos: el modelo versionado y el caché `latest_team_features`. La API **nunca** crea una `SparkSession`.

---

## 3. Reglas obligatorias

### 3.1 Sin fuga de datos (data leakage)
- Toda variable de un partido se calcula **solo con partidos anteriores** a ese partido.
- Ventanas móviles: `Window.partitionBy("team_id").orderBy("game_date", "game_id").rowsBetween(-N, -1)`. El `-1` es obligatorio: nunca incluir la fila actual.
- Las columnas de marcador del play-by-play (`SCORE`, `SCOREMARGIN`) **solo** se usan para construir la etiqueta. Nunca como variable de entrada.
- División de datos **temporal**, nunca aleatoria:
  - Entrenamiento: temporadas 1996-97 a 2018-19
  - Validación: 2019-20 a 2021-22
  - Prueba: 2022-23 a 2024-25
- Debe existir una prueba automatizada (`tests/test_no_leakage.py`) que tome partidos al azar, recalcule sus variables usando solo datos con `game_date < fecha_del_partido` y verifique que coinciden con `gold/matchups`.

### 3.2 Llaves
- `game_id` (string, 10 caracteres, con ceros a la izquierda, ej. `"0021500431"`) une todas las fuentes.
- `team_id` (int64, ej. `1610612738`) identifica a los equipos. **Nunca** usar la abreviatura como llave: cambia con las mudanzas (SEA→OKC, NJN→BKN, NOH→NOP, CHA/CHH).
- `game_date` (date) ordena los partidos.

### 3.3 API
- La API no importa `pyspark`.
- Lee el modelo desde `data/models/<version>/` y las variables desde `latest_team_features.parquet` al iniciar (ambos se copian del bucket a `data/` local para la demo).

### 3.4 Calidad de datos
- Después de cada join, verificar conteos. `gold/matchups` debe tener exactamente `2 × count(games)` filas para los partidos válidos.
- Partidos cuyo marcador reconstruido desde el play-by-play no coincide con `games` se marcan en `silver/data_quality_issues` y se excluyen del entrenamiento.

---

## 4. Fuentes de datos

| Fuente | URL | Contenido | Cobertura | Rol |
|---|---|---|---|---|
| Tracking SportVU | https://github.com/linouk23/NBA-Player-Movements | JSON comprimido en `.7z`, un archivo por partido. Coordenadas (x, y) de 10 jugadores y (x, y, z) del balón a 25 cuadros/s. ~631 partidos | 2015-16 | Volumen principal (>15 GB descomprimido, **por confirmar en Fase 0**) y definición de estilos |
| SportVU + PBP (Hugging Face) | https://huggingface.co/datasets/dcayton/nba_tracking_data_15_16 | Mismo tracking unido con play-by-play | 2015-16 | Referencia para alinear tracking con eventos (el loader usa un script; preferir el repo original) |
| Play-by-play y tiros | https://github.com/shufinskiy/nba_data | Play-by-play (stats.nba.com, data.nba.com, pbpstats.com) y shot details. Enlaces de descarga por temporada en el README | 1996-97 a 2024-25 | Variables de estilo para todas las temporadas |
| NBA Database (Kaggle) | https://www.kaggle.com/datasets/wyattowalsh/basketball | SQLite/CSV: tabla `game` con puntos local/visitante y ganador, `team`, `player`, etc. | Histórico | Etiquetas y catálogo de equipos |

### 4.1 Estructura del JSON de SportVU (por partido)

```json
{
  "gameid": "0021500431",
  "gamedate": "2015-12-23",
  "events": [
    {
      "eventId": "1",
      "visitor": {"teamid": 1610612759, "players": [{"playerid": 2225, "jersey": "...", "position": "..."}]},
      "home":    {"teamid": 1610612750, "players": [ ... ]},
      "moments": [
        [1, 1450912305000, 720.0, 24.0, null, [[-1, -1, 47.3, 25.1, 5.2], [1610612759, 2225, 45.1, 30.2, 0.0], "..."]]
      ]
    }
  ]
}
```

Cada `moment` = `[periodo, timestamp_ms, reloj_juego_s, reloj_tiro_s, null, posiciones]`.
Cada posición = `[team_id, player_id, x, y, z]`. El balón tiene `team_id = -1`, `player_id = -1`.
Cancha: 94 × 50 pies. Los eventos se traslapan entre sí: **deduplicar momentos** por `(game_id, period, game_clock)` antes de agregar.

---

## 5. Stack tecnológico

| Capa | Herramienta | Versión sugerida |
|---|---|---|
| Lenguaje | Python | 3.11 |
| Nube | Google Cloud: Cloud Storage (lakehouse) + Dataproc 2.2 (clúster efímero por sesión) | — |
| Procesamiento | PySpark | 3.5.x |
| Almacenamiento | Delta Lake (`delta-spark`) | 3.2.x (compatible con Spark 3.5) |
| Modelo | Spark MLlib, LightGBM, scikit-learn, SHAP | — |
| Notebook y gráficas | Jupyter, matplotlib | — |
| API y web | FastAPI, Pydantic v2, Uvicorn; una página HTML + JS sin framework | — |
| Pruebas | `pytest`, `httpx` (cliente de pruebas), `chispa` (asserts de DataFrames) | — |
| Contenedores | Docker, `docker compose` (pruebas locales y la API de la demo) | — |

---

## 6. Estructura del repositorio

```
nba-predictor/
├── PLAN.md                      # este archivo
├── README.md
├── Makefile                     # atajos: test, gcp-submit, gcp-ingest, silver, gold, train, api
├── pyproject.toml
├── docker-compose.yml           # spark-master, spark-worker x2 (pruebas locales), api
├── .gitignore                   # incluye data/
├── conf/
│   ├── settings.yaml            # rutas, temporadas, splits, tamaños de ventana
│   └── spark-defaults.conf
├── pipeline/                    # jobs de PySpark
│   ├── common/
│   │   ├── spark_session.py     # get_spark(app_name) con Delta configurado
│   │   ├── paths.py             # rutas del lakehouse desde settings.yaml
│   │   ├── schemas.py           # StructType explícitos de cada fuente
│   │   └── quality.py           # checks de conteo, nulos, unicidad
│   ├── bronze/
│   │   ├── ingest_games.py
│   │   ├── ingest_nba_data.py     # pbp y shots (mismo formato de origen)
│   │   ├── ingestion_log.py       # escritura bronze + registro filas/bytes
│   │   ├── preprocess_sportvu.py  # .7z → JSON Lines (Python, sin Spark)
│   │   └── ingest_sportvu.py
│   ├── silver/
│   │   ├── games_clean.py
│   │   ├── team_game.py
│   │   ├── tracking_team_game.py
│   │   └── team_style.py
│   ├── gold/
│   │   ├── elo.py
│   │   ├── features.py
│   │   ├── matchups.py
│   │   └── latest_team_features.py
│   └── gcp.py                   # entrada de jobs en Dataproc (make gcp-submit)
├── ml/
│   ├── baselines.py             # home, elo, logistic regression
│   ├── train.py                 # modelo principal + evaluación temporal
│   ├── ablation.py              # con/sin variables de estilo
│   ├── calibrate.py
│   ├── explain.py               # SHAP
│   ├── business_case.py         # simulación de pérdida del casino: momios Elo vs. modelo
│   └── export.py                # empaqueta modelo + metadata en data/models/<version>/
├── api/
│   ├── main.py                  # FastAPI: lifespan carga modelo y caché; endpoints de §9
│   ├── static/index.html        # página de consulta (selectores, probabilidad, momio, factores)
│   └── Dockerfile
├── notebooks/
│   └── proyecto.ipynb           # notebook anexo (R8): ETL sobre muestra + ≥ 5 gráficas
├── docs/
│   ├── progress.md              # bitácora de avances y números por fase
│   ├── documento.md             # documento final (formato de 5 secciones)
│   ├── data_dictionary.md       # columnas de cada tabla
│   └── styles.md                # catálogo de estilos con ejemplos
├── tests/
│   ├── pipeline/
│   ├── ml/
│   ├── api/
│   └── test_no_leakage.py
└── data/                        # fuera de git (en la nube: gs://elbucketdelaclasedeesteban/nba/)
    ├── raw/                     # descargas originales
    ├── lakehouse/
    │   ├── bronze/
    │   ├── silver/
    │   └── gold/
    └── models/
```

---

## 7. Modelo de datos (tablas del lakehouse)

### 7.1 Bronze (crudo, tipado, sin lógica de negocio)

| Tabla | Grano | Particiones | Columnas clave |
|---|---|---|---|
| `bronze/games` | partido | `season` | `game_id`, `game_date`, `season`, `season_type`, `team_id_home`, `team_id_away`, `pts_home`, `pts_away`, `wl_home` |
| `bronze/pbp` | evento | `season` | `game_id`, `eventnum`, `eventmsgtype`, `eventmsgactiontype`, `period`, `pctimestring`, `player1_team_id`, `score`, `scoremargin`, descripción |
| `bronze/shots` | tiro | `season` | `game_id`, `game_event_id`, `team_id`, `player_id`, `shot_zone_basic`, `shot_distance`, `loc_x`, `loc_y`, `shot_made_flag`, `shot_type` |
| `bronze/tracking` | posición (momento × entidad) | `game_id` | `game_id`, `event_id`, `period`, `ts_ms`, `game_clock`, `shot_clock`, `team_id`, `player_id`, `x`, `y`, `z` |
| `bronze/ingestion_log` | archivo | — | `source`, `file`, `rows`, `bytes`, `ingested_at` |

### 7.2 Silver (limpio, agregado al nivel equipo-partido)

| Tabla | Grano | Columnas principales |
|---|---|---|
| `silver/games` | partido | igual que bronze + `is_valid` (marcador PBP coincide), `home_win` |
| `silver/team_game` | equipo × partido | `game_id`, `team_id`, `opp_team_id`, `game_date`, `season`, `is_home`, `won`, `pts`, `opp_pts`, `possessions`, `pace`, `off_rtg`, `def_rtg`, `fga`, `fg3a`, `fg3a_rate`, `rim_fga_rate`, `midrange_fga_rate`, `ftr` (FTA/FGA), `tov_rate`, `oreb_rate`, `transition_pts_share`, `ast_rate`, y las mismas métricas **permitidas al rival** con prefijo `opp_` |
| `silver/tracking_team_game` | equipo × partido (solo 2015-16) | `avg_closest_def_dist_on_shots`, `pick_and_roll_freq`, `avg_speed`, `distance_ft`, `paint_touches`, `drives`, `opp_avg_closest_def_dist` |
| `silver/team_style` | equipo × partido | `off_style_<k>_prob`, `def_style_<k>_prob`, `off_style_label`, `def_style_label` |
| `silver/data_quality_issues` | partido | `game_id`, `issue`, `detail` |

### 7.3 Gold (listo para modelar y servir)

| Tabla | Grano | Contenido |
|---|---|---|
| `gold/team_features` | equipo × partido | Promedios móviles de `silver/team_game` y `silver/team_style` con ventanas de 5, 10 y 20 partidos (`rowsBetween(-N, -1)`), `elo_pre`, `rest_days`, `is_back_to_back`, `games_last_7d`, `win_streak` |
| `gold/matchups` | equipo A × partido (2 filas por partido) | Variables de A (`a_*`), de B (`b_*`), diferencias (`diff_*`), interacciones de estilo (`x_*`), `is_home_a`, `is_neutral`, etiqueta `a_won` |
| `gold/latest_team_features` | equipo | Última fila de `gold/team_features` por equipo, calculada como si el siguiente partido fuera hoy |

### 7.4 Variables de enfrentamiento (`x_*`)

Cruzan una dimensión ofensiva de A con la defensiva correspondiente de B:

| Variable | Fórmula |
|---|---|
| `x_three_vs_perimeter` | `a_fg3a_rate_l10 × b_opp_fg3_pct_allowed_l10` |
| `x_rim_vs_rim_protection` | `a_rim_fga_rate_l10 × b_opp_rim_fg_pct_allowed_l10` |
| `x_pace_gap` | `a_pace_l10 − b_pace_l10` |
| `x_tov_pressure` | `a_tov_rate_l10 × b_opp_tov_rate_forced_l10` |
| `x_oreb_vs_dreb` | `a_oreb_rate_l10 − b_dreb_rate_l10` |
| `x_style_matrix_<i>_<j>` | `a_off_style_i_prob × b_def_style_j_prob` (historial de victorias de ese cruce de estilos) |

---

## 8. Fases de desarrollo

### Fase 0 — Entorno

**Tareas**
- [x] Crear la estructura de carpetas de §6, `pyproject.toml`, `Makefile`, `.gitignore`.
- [x] `docker-compose.yml` con `spark-master`, 2 `spark-worker`, `mlflow`, `api`. Volumen compartido `./data:/data`.
- [x] `pipeline/common/spark_session.py`: `get_spark(app_name)` con Delta Lake configurado (`spark.sql.extensions`, `spark.sql.catalog.spark_catalog`).
- [x] `conf/settings.yaml` con rutas, temporadas, splits (§3.1) y tamaños de ventana.
- [x] Descargar 10 partidos de SportVU, descomprimir y **medir** tamaño promedio por partido. Extrapolar a ~631 partidos y registrar en `docs/progress.md`.
- [x] Job de prueba: leer un CSV, escribir una tabla Delta, leerla de vuelta.

**Criterios de aceptación**
- `make setup && make smoke` corre sin errores.
- `docs/progress.md` tiene la estimación del tamaño total de SportVU descomprimido. Si es < 15 GB, aplicar el plan B de §10 antes de seguir.

---

### Fase 1 — Ingesta histórica (bronze)

**Tareas**
- [x] Descargar fuentes completas a `data/raw/` (scripts reproducibles en `pipeline/bronze/`).
- [x] `ingest_games.py`: tabla `game` de Kaggle → `bronze/games` con esquema explícito.
- [x] `ingest_nba_data.py` (antes `ingest_pbp.py` + `ingest_shots.py`): CSV por temporada → `bronze/pbp`, `bronze/shots`, particionado por `season`.
- [x] `preprocess_sportvu.py` (Python puro, paralelo con `multiprocessing`): `.7z` → JSON Lines (un evento por línea). Evita leer JSON gigantes con `multiLine=True`, que no se puede paralelizar dentro de un archivo.
- [x] `ingest_sportvu.py`: JSON Lines → `explode(moments)` → `explode(positions)` → `bronze/tracking`, particionado por `game_id`.
- [x] Registrar en `bronze/ingestion_log` filas y bytes por archivo.

**Criterios de aceptación**
- Todas las tablas bronze existen y se pueden leer.
- `docs/progress.md` reporta filas y tamaño en disco por tabla, y el tamaño total de datos crudos procesados (≥ 15 GB).
- `bronze/games`: `game_id` único. → Kaggle trae 56 duplicados (All-Star con dos etiquetas); bronze conserva lo crudo y la unicidad se exige en `silver/games` (Fase 2).

---

### Fase 2 — Limpieza y nivel equipo-partido (silver)

**Tareas**
- [ ] `games_clean.py`: normalizar tipos y fechas, quitar duplicados, conservar solo temporada regular y playoffs, calcular `home_win`.
- [ ] Reconstruir el marcador final desde `bronze/pbp` (último `score` no nulo) y compararlo con `bronze/games`. Diferencias → `silver/data_quality_issues`, `is_valid = false`.
- [ ] `team_game.py`: agregar `bronze/pbp` + `bronze/shots` a una fila por equipo por partido con las métricas de §7.2. Posesiones: `FGA − OREB + TOV + 0.44 × FTA`.
- [ ] `tracking_team_game.py` (solo 2015-16): desde `bronze/tracking`, deduplicar momentos y calcular las métricas de §7.2. Distancia del defensor más cercano: en el momento de cada tiro (unir con `bronze/pbp` por `game_id`, `period` y reloj).
- [ ] Checks de calidad en `pipeline/common/quality.py` y pruebas con `chispa`.

**Criterios de aceptación**
- `silver/team_game` tiene exactamente 2 filas por partido válido.
- Porcentaje de partidos inválidos reportado en `docs/progress.md` (esperado < 2 %).
- Diccionario de datos en `docs/data_dictionary.md`.

---

### Fase 3 — Perfiles de estilo

**Tareas**
- [ ] Unir `silver/team_game` + `silver/tracking_team_game` para 2015-16 y estandarizar (`StandardScaler` de MLlib).
- [ ] Clustering con MLlib (`KMeans` o `GaussianMixture`), k entre 4 y 8, elegido por silhouette + interpretabilidad. Por separado para ofensiva y defensiva.
- [ ] Nombrar cada cluster según sus centroides (ej. "triples y ritmo alto", "juego interior", "protección del aro", "presión y robos") y documentarlo en `docs/styles.md` con equipos de ejemplo.
- [ ] Entrenar un clasificador (regresión logística multinomial) que prediga el cluster usando **solo** variables de play-by-play (sin tracking). Reportar su accuracy en 2015-16 con validación cruzada.
- [ ] Aplicarlo a todas las temporadas → `silver/team_style` con probabilidades por estilo.

**Criterios de aceptación**
- `docs/styles.md` describe cada estilo con sus métricas dominantes.
- El clasificador PBP→estilo tiene accuracy reportada; si es < 70 %, documentarlo como limitación.

---

### Fase 4 — Tabla de modelado (gold)

**Tareas**
- [ ] `elo.py`: Elo por equipo con K = 20, ventaja de local de 100 puntos y regresión de 25 % hacia 1505 entre temporadas. Guardar `elo_pre` (antes del partido). Elo es secuencial: calcular con Pandas/Python sobre `silver/games` ordenado y escribir de vuelta en Delta.
- [ ] `features.py`: promedios móviles (5, 10, 20) con `rowsBetween(-N, -1)`; `rest_days`, `is_back_to_back`, `games_last_7d`, `win_streak`. Inicio de temporada: si hay menos de N partidos previos en la temporada, completar con la temporada anterior y encoger hacia la media de la liga.
- [ ] `matchups.py`: self-join de `gold/team_features` por `game_id` con `a.team_id != b.team_id` → prefijos `a_`, `b_`, diferencias `diff_`, interacciones `x_` (§7.4), `is_home_a`, etiqueta `a_won`.
- [ ] `latest_team_features.py`: última fila por equipo + exportación a `data/lakehouse/gold/latest_team_features.parquet` para la API.
- [ ] `tests/test_no_leakage.py` (§3.1).

**Criterios de aceptación**
- `count(gold/matchups) == 2 × count(silver/games WHERE is_valid)`.
- `test_no_leakage.py` pasa.
- Ninguna columna de `gold/matchups` contiene información del mismo partido (revisar lista de columnas contra `docs/data_dictionary.md`).

---

### Fase 5 — Modelo

**Tareas**
- [ ] `baselines.py`: (1) siempre gana el local, (2) Elo → probabilidad logística, (3) regresión logística con variables básicas.
- [ ] `train.py`: modelo principal. Opción A: `GBTClassifier` de MLlib. Opción B: exportar `gold/matchups` a Parquet y entrenar LightGBM. Elegir según el desempeño en validación; documentar la decisión.
- [ ] Simetría: al predecir, evaluar (A, B) y (B, A), y promediar `p_a = (p(A,B) + 1 − p(B,A)) / 2`.
- [ ] `calibrate.py`: calibración isotónica o Platt con el set de validación; reportar ECE.
- [ ] `ablation.py`: mismo modelo con y sin variables `*_style_*` y `x_*`.
- [ ] `explain.py`: SHAP global (importancia) y por predicción.
- [ ] Registrar los experimentos (parámetros y métricas) en una tabla de `docs/progress.md`.
- [ ] `business_case.py`: en las temporadas de prueba, el casino publica momios justos con margen (vig) a partir de Elo; un apostador apuesta cuando el modelo le da ventaja. Medir la pérdida del casino y repetir con momios del modelo. Es la gráfica central del caso de negocio.
- [ ] `export.py`: `data/models/<version>/` con `model.*`, `feature_list.json`, `metadata.json` (versión, fecha, métricas de prueba, temporadas de entrenamiento).

**Métricas a reportar (en prueba 2022-23 a 2024-25):** accuracy, log loss, Brier score, ROC AUC, ECE, y una tabla comparativa contra los tres baselines.

**Criterios de aceptación**
- Modelo final supera al baseline Elo en log loss en el set de prueba (o el fallo queda documentado con la ablación).
- `metadata.json` contiene todas las métricas.

---

### Fase 6 — Extracción incremental — **FUERA DE ALCANCE**

Recortada por los lineamientos del proyecto (sin pipeline productivo ni infraestructura permanente). Los datos se congelan al final de 2024-25. Queda como **siguiente paso** en el documento: extractor diario de stats.nba.com (requiere IP residencial), `MERGE` incremental en Delta, orquestación con cron/Airflow y reentrenamiento periódico.

---

### Fase 7 — API y página web (demo local)

**Tareas**
- [ ] `api/main.py` con `lifespan`: carga modelo, `feature_list.json`, explicador SHAP y `latest_team_features.parquet` en memoria. Endpoints de §9 con esquemas Pydantic v2.
- [ ] Manejo de errores: 404 equipo inexistente, 422 `team_a == team_b`, 503 si el modelo no está cargado.
- [ ] `api/static/index.html`: dos selectores de equipo, local/visitante/neutral; muestra probabilidad de cada equipo, momio justo (decimal y americano) y los 3 factores principales. Servida por la misma API en `/`.
- [ ] Pruebas en `tests/api/` con el `TestClient`: caso feliz, errores, y que `p_a + p_b == 1`.
- [ ] `api/Dockerfile` (imagen slim, sin Java ni Spark); `make api` la levanta en `http://localhost:8000`.

**Criterios de aceptación**
- La página responde una predicción completa en la demo.
- `api/` no importa `pyspark` (verificar con `grep -r pyspark api/` → sin resultados).

---

### Fase 8 — Entregables académicos

**Tareas**
- [ ] `notebooks/proyecto.ipynb`: ETL sobre una muestra (bronze → silver → gold), con salidas visibles y una celda que explica cómo escala a los ~65 GB en Dataproc. Ejecutable por otra persona.
- [ ] ≥ 5 gráficas con título que diga la conclusión, p. ej.: volumen por fuente; estilos de juego (centroides); evolución del estilo de la liga 1996-2025; calibración modelo vs. Elo; pérdida simulada del casino Elo vs. modelo.
- [ ] Diagrama de arquitectura (fuentes, ingesta, almacenamiento, procesamiento, consumo) con alternativas descartadas: Docker local (sin disco), Dataproc Serverless (mínimo de DCU), BigQuery.
- [ ] Costo real de GCP (de la facturación) vs. beneficio simulado; riesgos y gobierno del dato (datos públicos sin datos personales, licencias de cada fuente).
- [ ] `docs/documento.md` con las 5 secciones de los lineamientos y presentación de 15 min.

**Criterios de aceptación**
- La lista de verificación de los lineamientos (§8 del enunciado) está completa.

---

## 9. Especificación de la API

Prefijo: `/api/v1`. Solo lectura.

| Método | Ruta | Descripción |
|---|---|---|
| POST | `/predict` | Probabilidad de victoria de un enfrentamiento + factores principales |
| POST | `/predict/batch` | Lista de enfrentamientos (máx. 50) |
| GET | `/teams` | Catálogo de equipos activos (para los selectores de la página) |
| GET | `/health` | Estado, versión del modelo, `features_as_of` |
| GET | `/` (sin prefijo) | Página web de consulta |

Recortados (siguientes pasos): `/predict/batch`, `/games/upcoming`, `/teams/{id}/profile`, `/teams/{id}/history`, `/model/info`, `/admin/reload`.

### 9.1 `POST /api/v1/predict`

**Request**
```json
{
  "team_a": 1610612738,
  "team_b": 1610612752,
  "home": "team_a",
  "game_date": "2026-11-24"
}
```
- `home`: `"team_a"` | `"team_b"` | `"neutral"`. Requerido.
- `game_date`: opcional; por defecto hoy. Se usa para calcular `rest_days` y `is_back_to_back` contra el último partido de cada equipo.
- `team_a != team_b`, si no → 422.

**Response 200**
```json
{
  "team_a": {"id": 1610612738, "name": "Boston Celtics", "abbreviation": "BOS", "win_probability": 0.64},
  "team_b": {"id": 1610612752, "name": "New York Knicks", "abbreviation": "NYK", "win_probability": 0.36},
  "top_factors": [
    {"feature": "x_three_vs_perimeter", "description": "Volumen de triples de BOS vs defensa perimetral de NYK", "impact": 0.07, "favors": "team_a"},
    {"feature": "b_is_back_to_back", "description": "NYK juega en días consecutivos", "impact": 0.04, "favors": "team_a"}
  ],
  "styles": {
    "team_a": {"offense": "triples y ritmo alto", "defense": "cambios constantes"},
    "team_b": {"offense": "juego interior", "defense": "protección del aro"}
  },
  "features_as_of": "2026-11-23",
  "model_version": "v1.0.0"
}
```
- `top_factors`: los 3 valores SHAP de mayor magnitud. La respuesta también incluye `fair_odds` (decimal y americano) por equipo, calculado como `1 / p`. `description` viene de un diccionario legible en `api/services/explainer.py`.

### 9.2 Esquemas Pydantic (referencia)

```python
from datetime import date
from typing import Literal
from pydantic import BaseModel, Field

class PredictRequest(BaseModel):
    team_a: int
    team_b: int
    home: Literal["team_a", "team_b", "neutral"]
    game_date: date | None = None

class TeamProbability(BaseModel):
    id: int
    name: str
    abbreviation: str
    win_probability: float = Field(ge=0, le=1)

class Factor(BaseModel):
    feature: str
    description: str
    impact: float
    favors: Literal["team_a", "team_b"]

class PredictResponse(BaseModel):
    team_a: TeamProbability
    team_b: TeamProbability
    top_factors: list[Factor]
    styles: dict[str, dict[str, str]]
    features_as_of: date
    model_version: str
```

---

## 10. Riesgos y mitigaciones

| Riesgo | Impacto | Mitigación |
|---|---|---|
| Fuga de datos | Precisión falsamente alta | §3.1 + `test_no_leakage.py` |
| Costo de GCP > 5 USD | Sin presupuesto | Clúster efímero (`--max-idle`, `--max-age`), workers spot, procesar una sola vez y reutilizar el lakehouse en GCS; borrar bucket al final |
| Datos congelados en 2024-25 | Predicciones no reflejan la temporada actual | Declararlo como limitación; extracción incremental como siguiente paso |
| SportVU descomprimido < 15 GB (**plan B**) | No se cumple el requisito | Medir en Fase 0. Si falta: sumar todo el play-by-play + shots + tablas intermedias; o agregar comentarios de r/nba (dumps de Pushshift en Academic Torrents) como fuente extra |
| JSON de SportVU muy grande por archivo | Executors sin memoria | Preprocesar a JSON Lines (Fase 1) |
| Estilos 2015-16 no generalizan | Perfiles poco confiables en otras épocas | Validar el clasificador por época; incluir la entropía de las probabilidades de estilo como variable |
| Partidos antiguos con datos rotos | Variables erróneas | Check de marcador PBP vs `games`; excluir inválidos |
| Inicio de temporada sin historial | Ventanas vacías | Arrastre de temporada anterior + encogimiento a la media |
| Cambios de plantilla | Perfil desactualizado | Ventanas cortas (5-10); extensión futura: variables a nivel jugador |

---

## 11. Cronograma (semanas relativas)

| Semana | Fases |
|---|---|
| S1 | F0 Entorno, inicio F1 |
| S2 | F1 Ingesta, inicio F2 |
| S3 | F2 Silver, inicio F3 |
| S4 | F3 Estilos, inicio F4 |
| S5 | F4 Gold, inicio F5 |
| S6 | F5 Modelo (**gate al final: ¿supera a Elo?**), inicio F7 |
| S7 | F7 API y página, F8 notebook y gráficas |
| S8 | F8 documento y presentación (ensayo ≤ 15 min) |

Las fases se traslapan porque cada una puede empezar con una muestra (25 o 100 partidos) mientras la anterior termina con los datos completos. Si el modelo no supera a Elo al final de S6, se documenta como hallazgo y la app sale con el mejor modelo disponible.

**Pendiente:** fecha de entrega real del proyecto, para convertir las semanas en fechas.

---

## 12. Comandos de referencia (`Makefile`)

```makefile
setup:        ## instala dependencias y levanta contenedores
smoke:        ## job de prueba Spark + Delta
gcp-ingest:   ## Fase 1 completa (Dataproc)
silver:       ## Fase 2
styles:       ## Fase 3
gold:         ## Fase 4
train:        ## Fase 5 (baselines + modelo + ablación + export)
api:          ## levanta la API y la página en http://localhost:8000
test:         ## pytest sin datos reales (Docker)
gcp-submit:   ## JOB=pipeline.x [ARGS=...] en Dataproc, DATA_ROOT=gs://…/nba
gcp-smoke:    ## job de prueba Spark + Delta sobre GCS
```

Ejemplo de ejecución de un job en la nube (detalle en `docs/progress.md` "Despliegue en Dataproc"):
```bash
make gcp-submit JOB=pipeline.silver.team_game
```
