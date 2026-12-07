# NBA Game Predictor

> Proyecto final de **Análisis de Datos Masivos**: probabilidad de victoria de partidos de la NBA calculada con **PySpark + Delta Lake en Google Cloud Dataproc** sobre **77 GB** de datos públicos, con perfiles de **estilo de juego** obtenidos del tracking de jugadores.

Este README es una guía para navegar el repositorio. El documento oficial de la entrega es [`docs/documento.md`](docs/documento.md) y el notebook anexo es [`notebooks/proyecto.ipynb`](notebooks/proyecto.ipynb).

---

## Contenido
1. [El problema de negocio](#1-el-problema-de-negocio)
2. [Resultados en una tabla](#2-resultados-en-una-tabla)
3. [Datos](#3-datos)
4. [Arquitectura](#4-arquitectura)
5. [El pipeline paso a paso (ETL)](#5-el-pipeline-paso-a-paso-etl)
6. [Calidad y pruebas](#6-calidad-y-pruebas)
7. [Cómo ejecutarlo](#7-cómo-ejecutarlo)
8. [Mapa del repositorio](#8-mapa-del-repositorio)
9. [Decisiones, limitaciones y siguientes pasos](#9-decisiones-limitaciones-y-siguientes-pasos)

---

## 1. El problema de negocio

**Caso hipotético:** una casa de apuestas fija sus momios con una probabilidad de referencia (un rating **Elo**, que solo considera quién ganó, por cuánto y dónde). Los apostadores informados detectan los partidos donde esa referencia se equivoca y el casino pierde dinero en ellos.

**Pregunta:** *¿puede el casino calcular sus propias probabilidades de victoria, mejores que la referencia, con datos públicos de la NBA, y cuánto dejaría de perder?*

**Respuesta corta:** sí. En las tres temporadas de prueba, el modelo está mejor calibrado que Elo. En la simulación, el casino pasa de **perder 682 unidades** (momios de Elo frente a un apostador con nuestro modelo) a **ganar 138** (momios del modelo frente a un apostador con Elo).

## 2. Resultados en una tabla

Prueba con las temporadas **2022-23 a 2024-25**, que el modelo nunca vio. La división es temporal: entrenamiento 1996-2019 y validación 2019-2022.

| Método | Exactitud | Log loss ↓ | Brier ↓ | AUC ↑ | Error de calibración ↓ |
|---|---|---|---|---|---|
| **Modelo (regresión logística)** | **64.6 %** | **0.623** | **0.217** | **0.708** | **1.3 %** |
| Modelo sin variables de estilo (ablación) | 64.4 % | 0.623 | 0.217 | 0.708 | 1.0 % |
| Elo (referencia actual) | 64.0 % | 0.635 | 0.222 | 0.697 | 4.4 % |
| Siempre gana el local | 55.8 % | 0.690 | 0.249 | 0.554 | 4.2 % |

| Simulación del casino (margen del 5 %, 1 unidad por apuesta) | Resultado del casino |
|---|---|
| Momios de Elo vs. apostador con el modelo | −682 unidades (−20.4 %) |
| Momios del modelo vs. apostador con Elo | +138 unidades (+4.4 %) |

**Hallazgo honesto:** las variables de estilo no mejoran la predicción (la ablación da la misma log loss), pero sí explican *por qué* un enfrentamiento favorece a un equipo. Detalle de todos los experimentos: [`docs/progress.md`](docs/progress.md).

## 3. Datos

| Fuente | Qué contiene | Volumen | Años |
|---|---|---|---|
| [SportVU](https://github.com/linouk23/NBA-Player-Movements) | Posición (x, y) de los 10 jugadores y del balón, 25 veces por segundo | **64.4 GB** JSON (632 partidos) | 2015-16 |
| [nba_data](https://github.com/shufinskiy/nba_data) | Play-by-play de stats.nba.com y detalle de cada tiro | 4.1 GB CSV | 1996-97 a 2024-25 |
| [Kaggle "basketball"](https://www.kaggle.com/datasets/wyattowalsh/basketball) | Resultados de partidos (solo para validar marcadores) | 0.02 GB CSV | 1946-2023 |

- **Total: 77 GB crudos** (68.5 GB ingeridos con Spark; el resto son los `.7z` originales y archivos de Kaggle no usados) → 23 GB en la capa bronze (Delta/Parquet). 1,447 millones de filas de tracking.
- Origen, licencia, formato y privacidad de cada fuente: [`docs/documento.md` §3e](docs/documento.md#3-revisión-y-uso-de-los-datos).
- Esquema de cada tabla, columna por columna: [`docs/data_dictionary.md`](docs/data_dictionary.md).

## 4. Arquitectura

```mermaid
flowchart LR
  subgraph Fuentes
    A[SportVU 64 GB<br/>.7z JSON] --- B[nba_data 4 GB<br/>CSV] --- C[Kaggle<br/>CSV]
  end
  Fuentes -->|download.py + preprocess 7z→JSONL| R[(Cloud Storage<br/>raw/)]
  R -->|Spark en Dataproc| BR[(Bronze<br/>Delta)]
  BR --> SI[(Silver<br/>partidos, box score,<br/>tracking, estilos)]
  SI --> GO[(Gold<br/>variables sin fuga,<br/>enfrentamientos)]
  GO -->|MLlib| M[Modelo<br/>+ predicciones]
  M --> NB[Notebook<br/>gráficas y resultados]
```

| Pieza | Elección | Por qué |
|---|---|---|
| Procesamiento | Apache Spark 3.5 en **Dataproc 2.2**, clúster efímero (3 nodos e2-standard-4 + 2 spot) | 64 GB de JSON no caben en una laptop; el clúster se borra solo (`--max-idle`, `--max-age`) para mantenerse en ≤ 5 USD |
| Almacenamiento | **Cloud Storage + Delta Lake**, arquitectura medallion | Los datos sobreviven al clúster; escrituras atómicas e idempotentes |
| Modelo | **Regresión logística de MLlib** | Rápida, interpretable y bien calibrada |
| Resultados | **Notebook de Jupyter** en el clúster | Muestra el ETL y las gráficas sin infraestructura adicional |

Alternativas descartadas (Docker local, Dataproc Serverless, BigQuery) y su justificación: [`docs/documento.md` §4j](docs/documento.md#4-proceso-de-desarrollo). Comando exacto para crear el clúster: [`docs/progress.md` → "Despliegue en Dataproc"](docs/progress.md).

## 5. El pipeline paso a paso (ETL)

Cada paso es un módulo de Python que corre como job de Spark en Dataproc (`make gcp-submit JOB=pipeline.<módulo>`).

### Extract → `raw/`
| Paso | Código | Qué hace |
|---|---|---|
| Descarga | [`pipeline/bronze/download.py`](pipeline/bronze/download.py) | Baja las tres fuentes de forma reproducible (índice de SportVU desde la API de GitHub) |
| Preprocesado | [`pipeline/bronze/preprocess_sportvu.py`](pipeline/bronze/preprocess_sportvu.py) | Descomprime los `.7z` a JSON de una línea por evento, en paralelo |

### Transform + Load → lakehouse Delta (`lakehouse/bronze`, `silver`, `gold`)

**Bronze**: el dato crudo, tipado y con linaje.

| Tabla | Código | Qué hace |
|---|---|---|
| `bronze/games` | [`ingest_games.py`](pipeline/bronze/ingest_games.py) | Resultados de Kaggle |
| `bronze/pbp`, `bronze/shots` | [`ingest_nba_data.py`](pipeline/bronze/ingest_nba_data.py) | Play-by-play y tiros; temporada y tipo desde el nombre del archivo |
| `bronze/tracking` | [`ingest_sportvu.py`](pipeline/bronze/ingest_sportvu.py) | `explode` de momentos → una fila por jugador por instante (1,447 M filas) |
| `bronze/ingestion_log` | [`ingestion_log.py`](pipeline/bronze/ingestion_log.py) | Escritura idempotente + filas y bytes por archivo de origen |
| — | [`schemas.py`](pipeline/common/schemas.py) | Tipos por **nombre** de columna (los CSV cambian de orden entre temporadas) |

**Silver**: limpio, validado y agregado por equipo-partido.

| Tabla | Código | Qué hace |
|---|---|---|
| (eventos limpios) | [`pbp.py`](pipeline/silver/pbp.py) | Quita duplicados, marca tiros/rebotes/pérdidas, asigna cada evento a uno de los dos equipos del partido |
| `silver/games`, `data_quality_issues` | [`games_clean.py`](pipeline/silver/games_clean.py) | Reconstruye el partido desde el play-by-play y valida el marcador contra la suma de eventos y contra Kaggle |
| `silver/team_game` | [`team_game.py`](pipeline/silver/team_game.py) | Box score avanzado: posesiones, ritmo, eficiencia, tasas de tiro por zona, rebote, pérdidas, y lo mismo permitido al rival |
| `silver/tracking_team_game` | [`tracking_team_game.py`](pipeline/silver/tracking_team_game.py) | Velocidad media y distancia del defensor más cercano al lanzar (2015-16) |
| `silver/team_style`, `style_catalog` | [`team_style.py`](pipeline/silver/team_style.py) | KMeans (k por silhouette) sobre 2015-16 + clasificador que extiende los estilos a 1996-2025 |

**Gold**: listo para modelar, sin fuga de datos.

| Tabla | Código | Qué hace |
|---|---|---|
| `gold/team_features`, `gold/matchups` | [`features.py`](pipeline/gold/features.py) | Elo partido a partido y promedios móviles de 5/10/20 partidos **anteriores** (`rowsBetween(-N, -1)`); 2 filas por partido |
| `gold/predictions`, `models/v1/model.json` | [`model.py`](pipeline/gold/model.py) | Regresión logística, baselines, ablación, simulación del casino y exportación |

Soporte común: [`paths.py`](pipeline/common/paths.py) (rutas locales o `gs://`), [`spark_session.py`](pipeline/common/spark_session.py) (Spark + Delta), [`quality.py`](pipeline/common/quality.py) (reportes de calidad), [`gcp.py`](pipeline/gcp.py) (punto de entrada de los jobs en Dataproc). Configuración: [`conf/settings.yaml`](conf/settings.yaml).

## 6. Calidad y pruebas

| Validación | Resultado |
|---|---|
| Partidos válidos (marcador = suma de eventos = Kaggle) | **36,561 de 36,668 (99.7 %)** |
| `silver/team_game` y `gold/matchups` = 2 × partidos válidos | 73,122 = 2 × 36,561 ✓ |
| Promedios 2015-16 vs. cifras oficiales de la NBA | puntos 102.6 vs 102.7 · % de triples 35.3 vs 35.4 |
| Clasificador de estilo solo con play-by-play | 85 % (ofensiva) · 90 % (defensa) |

En el camino se encontraron y corrigieron tres errores de los datos (registrados en [`docs/progress.md`](docs/progress.md)):
- Charlotte con el `team_id` de otra franquicia en 1996-2002.
- Rebotes "de equipo" que inflaban el rebote ofensivo.
- El registro de tiros va 2–3 s atrasado respecto al tracking.

Pruebas automatizadas (`pytest`, 13), con datos hechos a mano y resultados calculados de antemano:

| Archivo | Qué prueba |
|---|---|
| [`test_bronze.py`](tests/pipeline/test_bronze.py) | Ingesta de las 3 fuentes con líneas reales, re-ingesta idempotente, reporte de calidad |
| [`test_silver.py`](tests/pipeline/test_silver.py) | Marcador, duplicados, rebotes, tercer equipo, posesiones, tracking; diccionario vs. columnas reales |
| [`test_team_style.py`](tests/pipeline/test_team_style.py) | Una fila por equipo-partido, probabilidades que suman 1 |
| [`test_gold.py`](tests/pipeline/test_gold.py) | **Sin fuga de datos** (recalcula con partidos anteriores y compara), Elo, simetría P(A) + P(B) = 1 |
| [`test_download.py`](tests/pipeline/test_download.py), [`test_preprocess_sportvu.py`](tests/pipeline/test_preprocess_sportvu.py), [`test_spark_session.py`](tests/pipeline/test_spark_session.py) | Descargas, preprocesado y empaquetado para Dataproc |

## 7. Cómo ejecutarlo

Requisitos: un proyecto de GCP con un bucket y la API de Dataproc habilitada.

```bash
# 1. Crear el clúster efímero (comando completo en docs/progress.md)
gcloud dataproc clusters create nba-spark --region=us-central1 --image-version=2.2-debian12 --public-ip-address ...

# 2. En el master del clúster: clonar el repo y correr las fases
make gcp-smoke                                    # prueba Spark + Delta + GCS
make gcp-ingest                                   # raw -> bronze
make gcp-silver                                   # bronze -> silver + reporte de calidad
make gcp-submit JOB=pipeline.silver.team_style    # estilos de juego
make gcp-gold                                     # gold + modelo + exportación

# 3. Notebook con las gráficas
jupyter nbconvert --to notebook --execute --inplace notebooks/proyecto.ipynb

# 4. Borrar el clúster al terminar (los datos quedan en el bucket)
gcloud dataproc clusters delete nba-spark --region=us-central1
```

Pruebas locales (Docker, sin datos reales): `make test`. Todos los comandos están en el [`Makefile`](Makefile).

## 8. Mapa del repositorio

```
├── pipeline/
│   ├── bronze/          download, preprocess_sportvu, ingest_* , ingestion_log
│   ├── silver/          pbp, games_clean, team_game, tracking_team_game, team_style
│   ├── gold/            features (Elo + ventanas sin fuga), model (modelo + casino)
│   ├── common/          paths, spark_session, schemas, quality
│   └── gcp.py           entrada de los jobs en Dataproc
├── notebooks/proyecto.ipynb     anexo ejecutable: ETL de un partido + gráficas
├── docs/
│   ├── documento.md             documento oficial (5 secciones)
│   ├── presentacion.md          guion de la presentación de 15 min
│   ├── data_dictionary.md       diccionario de datos (bronze y silver)
│   ├── styles.md                catálogo de estilos de juego
│   └── progress.md              bitácora: despliegue, números y decisiones por fase
├── tests/pipeline/      pruebas automatizadas
├── conf/settings.yaml   rutas, temporadas, splits, ventanas, nombres de estilos
├── Makefile             comandos (local y Dataproc)
└── docker/, docker-compose.yml  entorno local de pruebas
```

| Documento | Para qué leerlo |
|---|---|
| [`docs/documento.md`](docs/documento.md) | La entrega: problema, datos, ETL, pruebas, resultados, costo, riesgos y recomendación |
| [`notebooks/proyecto.ipynb`](notebooks/proyecto.ipynb) | Ver el ETL de un partido de bronze a gold y las gráficas |
| [`docs/progress.md`](docs/progress.md) | Números reales de cada corrida en Dataproc y cómo se resolvió cada problema |
| [`docs/data_dictionary.md`](docs/data_dictionary.md) | Qué significa cada columna |
| [`docs/styles.md`](docs/styles.md) | Los 4 estilos ofensivos y 4 defensivos con ejemplos |
| [`docs/presentacion.md`](docs/presentacion.md) | Guion minuto a minuto |

## 9. Decisiones, limitaciones y siguientes pasos

**Decisiones clave:**
- Docker local → Dataproc, porque el disco no alcanzó para 64 GB de JSON.
- `silver/games` se construye desde el play-by-play porque Kaggle no cubre las últimas temporadas.
- Solo rebotes de jugador, como el box score oficial.
- Recorte de alcance según los lineamientos del curso: sin pipeline productivo ni infraestructura permanente.

**Limitaciones:**
- Tracking de una sola temporada.
- Estilos poco separados (silhouette ≈ 0.2), por eso se usan como probabilidades.
- El modelo no conoce lesiones ni alineaciones.
- Los datos terminan en 2024-25.

**Siguientes pasos:**
- Extracción diaria con `MERGE` incremental.
- Lesiones y alineaciones.
- Gradient boosting y calibración isotónica.
- Interfaz de consulta (API + página) para el trader.
