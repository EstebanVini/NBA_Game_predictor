# Predicción de partidos de la NBA con estilos de juego y datos masivos

**Proyecto final — Análisis de Datos Masivos** · Repositorio: `EstebanVini/NBA_Game_predictor` · Anexo: `notebooks/proyecto.ipynb`

---

## 1. Resumen ejecutivo

**a. Introducción.** Una casa de apuestas (caso hipotético) fija sus momios con probabilidades de victoria que toma de una referencia pública. Esa referencia está mal calibrada: los apostadores informados detectan los partidos donde el momio está "regalado" y el casino pierde dinero en ellos.

**Pregunta de negocio:** *¿puede el casino calcular sus propias probabilidades de victoria, mejores que la referencia, a partir de datos públicos de la NBA, y cuánto dejaría de perder?*

**Solución:** procesamos **77 GB** de datos públicos (play-by-play de 1996 a 2025, tiros, y el tracking de jugadores SportVU de 2015-16 con 1,447 millones de posiciones) con **Apache Spark en Google Cloud Dataproc** y un lakehouse **Delta Lake** en Cloud Storage. Con ellos construimos perfiles de **estilo de juego** de cada equipo, su forma reciente y un rating Elo, y entrenamos un modelo que da la probabilidad de victoria de cualquier enfrentamiento. El modelo calcula, para cada partido, la probabilidad de victoria de cada equipo y el momio justo que se deriva de ella.

**Resultado principal:** en las tres temporadas de prueba (2022-23 a 2024-25, que el modelo nunca vio), el modelo acierta el **64.6 %** de los partidos y está **mejor calibrado que Elo** (error de calibración 1.3 % vs. 4.4 %). En la simulación del casino:

| Escenario (3 temporadas, ~3,900 partidos, margen del 5 %) | Resultado del casino |
|---|---|
| Hoy: momios de Elo vs. un apostador que usa nuestro modelo | **−682 unidades** (pierde 20 % de lo apostado) |
| Propuesta: momios del modelo vs. un apostador que usa Elo | **+138 unidades** (gana 4.4 %) |

**Recomendación:** fijar los momios con las probabilidades del modelo. El costo de procesamiento fue de unos pocos dólares (≤ 5 USD), contra una diferencia de **820 unidades** apostadas en tres temporadas. Por ejemplo, con apuestas de 100 USD serían unos 82 mil USD.

---

## 2. Visión general del desarrollo

**b. Solución actual y propuesta.** Hoy el casino usa una probabilidad de referencia del tipo **Elo**: un rating por equipo que solo considera quién ganó, por cuánto y dónde se jugó. Proponemos un modelo que, además del Elo, usa:
- la **forma reciente** del equipo (promedios de los últimos 5, 10 y 20 partidos en eficiencia, ritmo, tiros, pérdidas y rebotes);
- el **descanso** (días desde el último partido, partidos en días consecutivos);
- el **estilo de juego** ofensivo y defensivo, y el **cruce de estilos** entre ataque y defensa (p. ej. un equipo perimetral contra una defensa que concede triples).

**c. Limitaciones de la solución actual (Elo).** No sabe *cómo* juega un equipo, solo si gana. Reacciona lento a cambios de forma y no considera el cansancio. En prueba está **descalibrado**: cuando dice 70 %, la frecuencia real se aleja más que la de nuestro modelo, y ese hueco es justo lo que explota un apostador informado.

**d. Propósito, uso y alcance.**
- **Beneficiario:** el área de *trading* (fijación de momios) de la casa de apuestas.
- **Decisión que apoya:** la línea de apertura de cada partido (probabilidad → momio con margen).
- **Frecuencia:** diaria en temporada (unos 1,230 partidos regulares por año). En este proyecto el histórico se procesa una vez; la actualización diaria queda como siguiente paso.
- **Uso:** el modelo produce, en lote, la probabilidad de victoria de cada equipo por partido (tabla `gold/predictions`); de ahí sale el momio justo `1 / p` al que el trader le aplica el margen. Una interfaz de consulta (API + página) queda como siguiente paso.
- **Fuera de alcance** (por los lineamientos): pipeline productivo, extracción diaria, infraestructura permanente.

---

## 3. Revisión y uso de los datos

**e. Orígenes y control de datos.**

| Fuente | Contenido | Formato | Tamaño crudo | Cobertura | Licencia / uso |
|---|---|---|---|---|---|
| SportVU (repositorio público `linouk23/NBA-Player-Movements`) | Posición (x, y) de los 10 jugadores y (x, y, z) del balón a 25 cuadros/s | JSON en `.7z`, uno por partido | **64.4 GB** (632 partidos; 631 con datos) | 2015-16 (primera mitad) | Datos publicados por la NBA; uso académico |
| nba_data (`shufinskiy/nba_data`) | Play-by-play de stats.nba.com y detalle de cada tiro | CSV por temporada | 4.1 GB (58 archivos) | 1996-97 a 2024-25 | Repositorio público; datos de stats.nba.com, uso no comercial |
| Kaggle "basketball" (wyattowalsh) | Resultados de partidos | CSV | 0.02 GB | 1946-2023 | Licencia indicada en Kaggle; solo para validar marcadores |

- **Total: 77 GB crudos descargados y procesados** (incluye los `.7z` originales, 3.8 GB, y el dataset completo de Kaggle, 4.7 GB). **68.5 GB** se ingieren con Spark a bronze (según `bronze/ingestion_log`), que ocupa 23 GB en Delta/Parquet.
- **Privacidad:** son datos públicos de un deporte profesional. No incluyen datos personales sensibles, solo identificadores públicos de jugadores y equipos.
- **Responsable:** el equipo del proyecto. Las fuentes se descargan con un script reproducible (`pipeline/bronze/download.py`).

**f. Preparación: carga al data lake y esquema.** Los crudos se suben a `gs://…/nba/raw/` y se cargan en un lakehouse **Delta Lake** con arquitectura medallion:
- **Bronze:** el dato crudo, tipado y sin reglas de negocio. Se lee como texto y se convierte cada columna **por nombre** a su tipo (`pipeline/common/schemas.py`). Cada fila guarda el archivo de origen (`source_file`) y `bronze/ingestion_log` registra filas y bytes por archivo.
- **Silver:** partidos limpios y validados, box score avanzado por equipo-partido, métricas de tracking y estilos.
- **Gold:** variables de cada partido calculadas **solo con partidos anteriores**, enfrentamientos (2 filas por partido) y las predicciones del modelo.
- **Llaves comunes:** `game_id` (texto de 10 caracteres), `team_id` (entero) y `game_date`. La abreviatura nunca se usa como llave porque cambia con las mudanzas (SEA→OKC, NJN→BKN).
- **Diccionario de datos completo:** `docs/data_dictionary.md`.

**g. Limpieza y tratamiento.**

| Problema | Regla | Motivo |
|---|---|---|
| Eventos repetidos en el play-by-play (~0.01 %) | `dropDuplicates(game_id, eventnum)` | No contar dos veces un tiro |
| 56 partidos duplicados en Kaggle (All-Star) | Solo temporada regular y playoffs; un registro por partido | Unicidad del partido |
| Rebotes "de equipo" (balón muerto) | Solo rebotes de jugador | Inflaban el % de rebote ofensivo de 23 % a 31 % |
| Eventos de Charlotte (1996-2002) con el id de otra franquicia | Se reasignan al local o al visitante según la columna de la descripción | Aparecía un "tercer equipo" en 4,950 filas |
| Momentos de tracking repetidos entre eventos | Ordenar por jugador y tiempo; descartar Δt = 0 y velocidades imposibles (> 30 pies/s) | Velocidad realista (~6 pies/s) |
| Registro de tiros 2-3 s atrasado respecto al tracking | El momento del lanzamiento es cuando el balón está más cerca del tirador en los 4 s previos | La distancia al defensor pasó de 9 a ~5 pies, en línea con la NBA |
| Métricas nulas (división entre cero, partido sin tiros) | Fila conservada; el modelo descarta solo las filas sin historia previa | No inventar valores |

**h. Integridad.**

| Validación | Resultado |
|---|---|
| Marcador del play-by-play = suma de los puntos evento por evento | 102 partidos no cuadran → marcados como inválidos |
| Marcador del play-by-play = Kaggle | 5 diferencias → inválidos |
| Partidos válidos | **36,561 de 36,668 (99.7 %)** |
| `silver/team_game` = 2 × partidos válidos | 73,122 = 2 × 36,561 ✓ |
| `gold/matchups` = 2 × partidos válidos | 73,122 ✓ |
| Promedios 2015-16 vs. oficiales de la NBA | Puntos 102.6 vs 102.7; % de triples 35.3 vs 35.4; triples por tiro 28.4 % vs 28.5 % |
| Sin fuga de datos | Prueba automática que recalcula variables con partidos anteriores y compara con gold |
| Pruebas automatizadas | 13 pruebas (bronze, silver, estilos, gold) |

Detalle de todo el registro de validaciones: `docs/progress.md`.

**i. Limitaciones de los datos.**
- **Tracking solo de 2015-16** (631 partidos, la mitad de una temporada). Los estilos se definen con esa temporada y se extienden a otras épocas con un clasificador basado en play-by-play (85 % de acierto en ofensiva y 90 % en defensa).
- **Estilos poco separados** (silhouette ≈ 0.2): son tendencias continuas, no grupos nítidos. Por eso se usan probabilidades.
- **Sesgo de época:** la proporción de tiros de tres pasó de 21 % (1996-97) a 42 % (2024-25); en temporadas antiguas casi todos los equipos caen en "media distancia clásica".
- **Antigüedad:** los datos terminan en 2024-25 (sin actualización diaria).
- **Sin lesiones ni alineaciones:** el modelo no sabe quién juega cada noche, que es la principal ventaja que le queda a un apostador profesional.

---

## 4. Proceso de desarrollo

**j. Metodología y arquitectura.**

```mermaid
flowchart LR
  subgraph Fuentes
    A[SportVU 64 GB<br/>.7z JSON] --- B[nba_data 4 GB<br/>CSV] --- C[Kaggle<br/>CSV]
  end
  Fuentes -->|download.py + preprocess 7z→JSONL| R[(GCS raw/)]
  R -->|Spark en Dataproc| BR[(Bronze<br/>Delta)]
  BR --> SI[(Silver<br/>partidos, box score,<br/>tracking, estilos)]
  SI --> GO[(Gold<br/>features sin fuga,<br/>matchups)]
  GO -->|MLlib| M[Modelo + JSON]
  M --> P[(gold/predictions<br/>probabilidad por partido)]
  P --> NB
  GO --> NB[Notebook<br/>gráficas]
```

| Componente | Elección | Por qué | Alternativas descartadas |
|---|---|---|---|
| Procesamiento | **Apache Spark 3.5 en Dataproc 2.2** (clúster efímero: 3 nodos e2-standard-4 + 2 spot) | Spark obligatorio; 64 GB de JSON no caben en una laptop; el clúster se borra solo tras 30-120 min de inactividad | Docker local (se acabó el disco y era lento); Dataproc Serverless (mínimo de cómputo caro para este presupuesto); BigQuery (no es Spark) |
| Almacenamiento | **Cloud Storage + Delta Lake** | Los datos sobreviven al clúster; Delta da escrituras atómicas e idempotentes y esquema | HDFS del clúster (se pierde al borrarlo) |
| Modelo | **Regresión logística (MLlib)** con estandarización | Rápida, interpretable (cada factor tiene un coeficiente) y bien calibrada | Gradient boosting (más tiempo y menos interpretable, ganancia incierta) |
| Consumo | **Notebook de Jupyter en el clúster** + tabla `gold/predictions` | Muestra el ETL, las gráficas y las predicciones sin infraestructura adicional (KISS) | API + página web (pospuesta: fuera del alcance de los lineamientos) |

**ETL por fase:**
- **Extract:** `download.py` descarga las tres fuentes y `preprocess_sportvu.py` descomprime los `.7z` a JSON de una línea por evento (en paralelo). Todo se sube a `gs://…/raw/`.
- **Transform:**
  - *Bronze:* tipado por nombre de columna; el tracking se aplana (`explode`) de momentos a una fila por jugador por instante (1,447 M filas).
  - *Silver:* se reconstruye el partido desde el play-by-play y se valida el marcador. Se calculan posesiones, eficiencia, ritmo y tasas de tiro por zona por equipo, más la velocidad y la distancia al defensor desde el tracking.
  - *Estilos:* KMeans sobre 2015-16 (k elegido por silhouette) y un clasificador que extiende los estilos a 1996-2025.
  - *Gold:* Elo partido a partido y promedios móviles con `rowsBetween(-N, -1)`, es decir, **solo partidos anteriores**.
- **Load:** cada tabla se escribe en Delta (sobrescritura idempotente, particionada por temporada). El modelo (coeficientes y métricas) se exporta a `models/v1/model.json` y las predicciones de prueba a `gold/predictions` y `models/v1/predictions.csv`.

**k. Pruebas.**
- **Pruebas automatizadas** (`pytest`, 13): cada regla de limpieza con datos hechos a mano y resultados calculados de antemano. Incluyen la prueba de no fuga y la simetría (P(A) + P(B) = 1).
- **Contra qué se comparó el modelo:**
  - División temporal: entrenamiento 1996-2019, validación 2019-2022 (para elegir la regularización) y prueba 2022-2025.
  - Baselines: "siempre gana el local" y Elo.
  - Ablación: el mismo modelo sin variables de estilo.

| Prueba 2022-23 a 2024-25 | Exactitud | Log loss ↓ | Brier ↓ | AUC ↑ | Error de calibración ↓ |
|---|---|---|---|---|---|
| **Modelo** | **64.6 %** | **0.623** | **0.217** | **0.708** | 1.3 % |
| Modelo sin estilos | 64.4 % | 0.623 | 0.217 | 0.708 | 1.0 % |
| Elo | 64.0 % | 0.635 | 0.222 | 0.697 | 4.4 % |
| Siempre gana el local | 55.8 % | 0.690 | 0.249 | 0.554 | 4.2 % |

**Qué encontramos:**
- El modelo supera a Elo en todas las métricas, y sobre todo en **calibración**, que es lo que importa para fijar momios.
- Las variables de estilo **no mejoran** la predicción por sí solas (misma log loss que sin ellas): la forma reciente ya captura casi todo. Sí aportan la **explicación** del enfrentamiento que ve el trader.
- Las pruebas encontraron tres errores que corregimos: el tercer `team_id` de Charlotte, los rebotes de equipo y el desfase del registro de tiros.

---

## 5. Resultados y conclusiones

**Hallazgos (gráficas en el notebook anexo):**
1. **Volumen:** 68.5 GB ingeridos a bronze; el tracking es ~94 % del volumen. Es la razón de usar Spark en la nube.
2. **Estilos (2015-16):** 4 ofensivos y 4 defensivos (`docs/styles.md`):
   - *Ofensivos:* "Ritmo alto sin media distancia" (ATL, HOU), "Perimetral (triples)" (CLE, DAL), "Media distancia clásica" (SAS, MIN) y "Físico: rebote ofensivo" (OKC, DET).
   - *Defensivos:* "Presión individual" (BOS, IND), "Protege el aro" (SAS), "Concede triples" (HOU, SAC) y "Cierra el perímetro" (MIL, LAL).
3. **Evolución de la liga:** el peso de los estilos cambia por época; la NBA migró de la media distancia al triple.
4. **Calibración:** las probabilidades del modelo coinciden con la frecuencia real mejor que las de Elo.
5. **Casino:** con momios de Elo, el casino pierde 682 unidades en 3 temporadas frente a un apostador con el modelo; con momios del modelo, gana 138.

**Respuesta a la pregunta:** sí. Con datos públicos y Spark, el casino puede calcular probabilidades **mejor calibradas que la referencia Elo**. En la simulación, eso convierte una pérdida del 20 % de lo apostado por apostadores informados en una ganancia del 4.4 %.

**Costo contra beneficio.**

| Concepto | Monto |
|---|---|
| Dataproc + Compute Engine (clústeres efímeros, ~0.70 USD/h con todo el clúster encendido) | **[completar con Facturación de GCP]** (presupuesto ≤ 5 USD) |
| Cloud Storage (~100 GB, ~0.02 USD/GB-mes) | ~2 USD/mes mientras se conserven los datos |
| Beneficio simulado (3 temporadas) | +820 unidades apostadas (de −682 a +138) |

El costo es despreciable frente al beneficio: una sola noche de apuestas cubre el procesamiento de todo el histórico.

**Riesgos.**

| Riesgo | Mitigación |
|---|---|
| Fuga de datos (variables con información del mismo partido) | Ventanas `rowsBetween(-N, -1)`, división temporal, prueba automática |
| Lesiones y alineaciones no incluidas | Siguiente paso: integrar reportes de lesiones; el trader ajusta manualmente |
| Estilos definidos con una sola temporada | Probabilidades en vez de etiquetas; validar por época |
| Los apostadores aprenden y el modelo envejece | Reentrenar cada temporada |
| Términos de uso de las fuentes (stats.nba.com) | Uso académico; un uso comercial requiere licencia de datos oficial |
| Costo de la nube fuera de control | Clúster efímero con `--max-idle` y `--max-age`; se borra al terminar |

**Gobierno del dato:**
- Linaje por archivo (`source_file`, `ingestion_log`).
- Calidad registrada en `silver/data_quality_issues`.
- Diccionario de datos versionado en el repositorio.
- Datos públicos sin información personal sensible.
- Capas separadas: bronze es inmutable respecto al origen y silver/gold se reconstruyen desde él.
- Accesos al bucket controlados por IAM del proyecto GCP.

**Siguientes pasos:**
1. Extracción diaria de stats.nba.com con `MERGE` incremental en Delta y orquestación (Airflow/Cloud Composer).
2. Lesiones y alineaciones probables.
3. Gradient boosting y calibración isotónica.
4. Explicaciones SHAP por predicción.
5. Comparar contra momios reales del mercado.
6. Interfaz de consulta para el trader (API FastAPI + página web que lea el modelo exportado, sin Spark).

**Recomendación final:** adoptar el modelo como base de las líneas de apertura del casino en lugar de Elo, con revisión humana del trader para lesiones. Empezar con un piloto de una temporada que compare la ganancia real contra la referencia actual.

---

## Anexo
- Notebook: `notebooks/proyecto.ipynb`. Se ejecuta en el clúster Dataproc con `jupyter nbconvert --execute`: hace el ETL de un partido de muestra de bronze a gold y genera las 5 gráficas.
- Cómo reproducir todo: `docs/progress.md` ("Despliegue en Dataproc") y `Makefile` (`gcp-ingest`, `gcp-silver`, `team_style`, `gcp-gold`).
