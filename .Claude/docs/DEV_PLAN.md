# DEV_PLAN — Plan de ejecución (aprobado 2026-11-23)

## Contexto
El repo solo tiene `README.md` y `.Claude/docs/PLAN.md` (especificación de 8 fases: entorno → bronze → silver → estilos → gold → modelo → extractor → API). Este plan define quién hace cada tarea, cómo se prueba y cuándo se revisa, para ejecutarlo fase por fase con aprobación entre fases.

Decisiones ya tomadas (respuestas del usuario):
- **Revisión de calidad:** `ponytail` no es un subagente sino un plugin (skills + hook `SubagentStart` que ya inyecta sus directivas en cada subagente). La revisión de fase = el agente principal corre la skill `ponytail:ponytail-review` sobre `git diff <tag-fase-anterior>..HEAD` y aplica los hallazgos.
- **Rutas:** todo en la carpeta existente `.Claude/docs/` → `DEV_PLAN.md`, `STATUS.md`, `phases/fase-N.md`. `CLAUDE.md` en la raíz. `docs/progress.md`, `docs/data_dictionary.md`, `docs/styles.md` en `docs/` como pide PLAN.md.
- **Entorno:** el host tiene Python 3.14 y Java 25 (incompatibles con PySpark 3.5). Todo corre en Docker: imagen `spark` propia (Python 3.11 + Java 17 + PySpark 3.5.x + delta-spark 3.2.x) usada por master, workers, jobs y pytest; imagen `api` slim aparte (sin Java/Spark). Recursos: 12 núcleos, 30 GB RAM, 173 GB libres (suficiente para ≥15 GB + lakehouse).

---

## Paso 1 — Inventario de agentes

Ubicaciones revisadas: `.Claude/Agents/` (vacía), `~/.claude/agents/` (no existe), `~/.claude/plugins/cache/` (7 plugins). Todos los voltagent tienen herramientas `Read, Write, Edit, Bash, Glob, Grep` salvo donde se indica.

### Relevantes para este proyecto
| Nombre | Ubicación | Modelo | Bueno en | Uso aquí |
|---|---|---|---|---|
| `voltagent-data-ai:data-engineer` | plugin voltagent-data-ai | sonnet | Pipelines ETL, calidad de datos, Spark/Delta | Bronze, silver, gold, merge_daily |
| `voltagent-data-ai:data-scientist` | voltagent-data-ai | sonnet | EDA, clustering, interpretación estadística | Fase 3 (estilos) |
| `voltagent-data-ai:ml-engineer` | voltagent-data-ai | sonnet | Entrenamiento, evaluación, reentrenamiento | Fase 5, reentrenamiento semanal |
| `voltagent-data-ai:mlops-engineer` | voltagent-data-ai | sonnet | MLflow, versionado de modelos | Respaldo si MLflow da problemas |
| `voltagent-lang:python-pro` | voltagent-lang | sonnet | Python tipado, async, multiprocessing | preprocess_sportvu, elo, extractor |
| `voltagent-lang:fastapi-developer` | voltagent-lang | sonnet | FastAPI, Pydantic v2, lifespan | Fase 7 (y /health en F6) |
| `voltagent-infra:docker-expert` | voltagent-infra | sonnet | Imágenes y compose | docker-compose, Dockerfiles |
| `voltagent-dev-exp:documentation-engineer` | voltagent-dev-exp | haiku (sin Bash) | Documentación | data_dictionary.md |
| `Explore` (built-in) | integrado | — | Búsqueda de solo lectura | Revisar qué existe antes de cada fase |

### Disponibles, no usados (sin rol en el proyecto)
- **voltagent-core-dev:** api-designer, auth-integration-engineer, backend-developer, design-bridge, electron-pro, frontend-developer, fullstack-developer, graphql-architect, microservices-architect, mobile-developer, ui-designer, webhook-engineer, websocket-engineer.
- **voltagent-lang:** angular, cpp, csharp, django, dotnet×2, elixir, expo, flutter, golang, java, javascript, kotlin, laravel, nextjs, node, php, powershell×2, rails, react, rust, spring-boot, sql-pro, swift, symfony, typescript, vue.
- **voltagent-infra:** azure, cloud-architect, database-administrator, deployment-engineer, devops-engineer, devops-incident-responder, incident-responder, kubernetes, network, platform, security, sre, terraform, terragrunt, windows-infra-admin.
- **voltagent-data-ai:** ai-engineer, data-analyst, database-optimizer, llm-architect, machine-learning-engineer (solapa con ml-engineer), nlp-engineer, postgres-pro, prompt-engineer, reinforcement-learning-engineer.
- **voltagent-dev-exp:** build-engineer, cli-developer, dependency-manager, docs-drift-editor, dx-optimizer, git-workflow-manager, legacy-modernizer, mcp-developer, powershell×2, readme-generator, refactoring-specialist, slack-expert, tooling-engineer, visual-asset-generator.
- **voltagent-meta:** agent-installer, agent-organizer, codebase-orchestrator, context-manager, error-coordinator, it-ops-orchestrator, knowledge-synthesizer, memory-curator, multi-agent-coordinator, performance-monitor, task-distributor, workflow-orchestrator.
- **Built-in:** general-purpose, Plan, claude, claude-code-guide, statusline-setup, web-fetch.
- **travel-agent:** skill, no aplica.

### `ponytail` (plugin `ponytail@ponytail` 4.10.3)
No es un agente. Componentes: skill `ponytail` (modo, activo en `full`), `ponytail-review` (revisión de diff), `ponytail-audit` (todo el repo), `ponytail-debt` (lista de comentarios `ponytail:`); hook `SubagentStart` que inyecta las directivas en cada subagente.

### Directivas de `ponytail` (obligatorias para todo el código)
1. Antes de escribir, entiende el problema: lee la tarea y el código que toca, traza el flujo completo.
2. Escalera, quedarse en el primer peldaño que funcione: ¿hace falta? (YAGNI) → ¿ya existe en el repo? → ¿stdlib? → ¿función nativa de la plataforma? → ¿dependencia ya instalada? → ¿una línea? → solo entonces, el mínimo código que funcione.
3. Bug = causa raíz: revisa todos los llamadores y corrige en la función compartida.
4. Sin abstracciones no pedidas: nada de interfaz con una implementación, factory con un producto, ni config para valores que no cambian.
5. Sin boilerplate ni andamiaje "para después".
6. Borrar antes que agregar. Aburrido antes que ingenioso.
7. Mínimo de archivos; el diff más corto que funcione, pero en el lugar correcto.
8. Pedido complejo: entrega la versión simple y menciona lo que se omitió en la misma respuesta.
9. Entre dos opciones de stdlib del mismo tamaño, la correcta en casos borde.
10. Atajos deliberados con techo conocido llevan comentario `# ponytail: <techo>, <cómo mejorarlo>`.
11. Nunca simplificar: validación de entradas en fronteras de confianza, manejo de errores que evita pérdida de datos, seguridad, accesibilidad, lo pedido explícitamente.
12. Lógica no trivial (ramas, ciclos, parsers, dinero/seguridad) deja UNA prueba ejecutable mínima; las triviales no necesitan prueba.
13. Salida: código primero, luego máximo tres líneas ("omitido: X, agregar cuando Y"). Las explicaciones pedidas (reportes por fase) sí van completas.

---

## Paso 2 — Plan por fase

Convenciones para todas las fases:
- Ejecución: `make <target>` envuelve `docker compose run --rm spark ...`. Pruebas unitarias con DataFrames pequeños (`chispa`) en `make test`; pruebas sobre datos reales marcadas `@pytest.mark.data` en `make test-data`.
- Antes de cada fase: `Explore` (o lectura directa) para ver qué existe.
- Cada delegación lleva: sección de PLAN.md de la fase, directivas ponytail, archivos de entrada/salida, comando de prueba esperado.
- Después de cada tarea: prueba → STATUS.md → commit `fase-N: <tarea>`.
- Fin de fase: `ponytail-review` sobre `git diff fase-<N-1>..HEAD` → aplicar → `make test` → criterios → `.Claude/docs/phases/fase-N.md` + `docs/progress.md` → `- [x]` en PLAN.md y DEV_PLAN.md → `git tag fase-N` → resumen y espera de confirmación.

### Fase 0 — Entorno
| # | Tarea | Agente | Archivos | Prueba |
|---|---|---|---|---|
| 0.1 | Estructura §6 (solo carpetas que se usan ya), `pyproject.toml`, `Makefile`, `.gitignore` (`data/`), commit inicial de `.Claude/` | principal (trivial) | raíz | `git check-ignore data/x` |
| 0.2 | `docker/spark.Dockerfile`, `docker-compose.yml` (spark-master, 2 workers, mlflow, api placeholder, `./data:/data`) | docker-expert | `docker-compose.yml`, `docker/spark.Dockerfile` | `docker compose up -d && docker compose ps` |
| 0.3 | `pipeline/common/spark_session.py` (`get_spark`), `pipeline/common/paths.py`, `conf/settings.yaml` | data-engineer | `pipeline/common/*`, `conf/*` | `tests/pipeline/test_spark_session.py` |
| 0.4 | Job smoke: CSV → Delta → leer | data-engineer | `pipeline/smoke.py` | `make smoke` |
| 0.5 | Descargar 10 partidos SportVU, descomprimir, medir, extrapolar a 631 → `docs/progress.md` | principal (descarga y medición, sin código reutilizable) | `docs/progress.md` | número en progress.md |

Paralelo: 0.2 ∥ 0.3 ∥ 0.5 tras 0.1; 0.4 depende de 0.2+0.3.
Criterios:
- `make setup && make smoke` → exit 0.
- `grep -i "sportvu" docs/progress.md` muestra la estimación en GB. Si < 15 GB → plan B (§10) antes de F1: me detengo y propongo.

### Fase 1 — Ingesta bronze
| # | Tarea | Agente | Archivos |
|---|---|---|---|
| 1.1 | Scripts reproducibles de descarga (Kaggle, nba_data, SportVU) | data-engineer | `pipeline/bronze/download.py` |
| 1.2 | `ingest_games.py` + esquema en `schemas.py` | data-engineer | `pipeline/bronze/ingest_games.py`, `pipeline/common/schemas.py` |
| 1.3 | `ingest_pbp.py`, `ingest_shots.py` (partición `season`) | data-engineer | `pipeline/bronze/ingest_{pbp,shots}.py` |
| 1.4 | `preprocess_sportvu.py` (.7z → JSON Lines, `multiprocessing`) | python-pro | `pipeline/bronze/preprocess_sportvu.py` |
| 1.5 | `ingest_sportvu.py` (explode moments/positions, partición `game_id`) | data-engineer | `pipeline/bronze/ingest_sportvu.py` |
| 1.6 | `bronze/ingestion_log` (filas, bytes por archivo) dentro de cada ingest | data-engineer | los mismos |

Paralelo: 1.2 ∥ 1.3 ∥ 1.4 tras 1.1; 1.5 tras 1.4. Pruebas unitarias con fixtures mínimos (2 filas CSV, 1 JSON de SportVU recortado) en `tests/pipeline/test_bronze.py`.
Criterios:
- `make test-data K=bronze` → lee las 5 tablas bronze (prueba `test_bronze_tables_readable`).
- `test_games_game_id_unique`: `count() == countDistinct(game_id)`.
- `du -sh data/raw` y tamaños por tabla registrados en `docs/progress.md`; total crudo procesado ≥ 15 GB.
- Prerrequisito del usuario: credenciales de Kaggle (`~/.kaggle/kaggle.json`) — se pedirán al iniciar F1.

### Fase 2 — Silver
| # | Tarea | Agente | Archivos |
|---|---|---|---|
| 2.1 | `quality.py` (conteos, nulos, unicidad) | data-engineer | `pipeline/common/quality.py` |
| 2.2 | `games_clean.py` + reconstrucción de marcador desde PBP → `data_quality_issues`, `is_valid` | data-engineer | `pipeline/silver/games_clean.py` |
| 2.3 | `team_game.py` (métricas §7.2, posesiones) | data-engineer | `pipeline/silver/team_game.py` |
| 2.4 | `tracking_team_game.py` (dedupe momentos, defensor más cercano al tiro) | data-engineer | `pipeline/silver/tracking_team_game.py` |
| 2.5 | `docs/data_dictionary.md` | documentation-engineer (lee esquemas reales que le paso) | `docs/data_dictionary.md` |

Paralelo: 2.1 primero; 2.2 → 2.3; 2.4 ∥ 2.2/2.3; 2.5 al final. Pruebas `chispa` en `tests/pipeline/test_silver.py` (posesiones, dedupe, marcador).
Criterios:
- `test_team_game_two_rows_per_valid_game` (datos reales) pasa.
- `% inválidos` en `docs/progress.md` (esperado < 2 %; si no, me detengo).
- `test -s docs/data_dictionary.md` y cubre cada tabla silver (prueba que compara columnas reales vs. el diccionario).

### Fase 3 — Estilos
| # | Tarea | Agente | Archivos |
|---|---|---|---|
| 3.1 | Join 2015-16 + `StandardScaler`; KMeans/GMM k=4..8 por ofensiva/defensiva, silhouette | data-scientist | `pipeline/silver/team_style.py` |
| 3.2 | Nombrar clusters → `docs/styles.md` con equipos de ejemplo | data-scientist | `docs/styles.md` |
| 3.3 | Clasificador multinomial PBP→estilo, CV en 2015-16 | data-scientist | `pipeline/silver/team_style.py` |
| 3.4 | Aplicar a todas las temporadas → `silver/team_style` | data-engineer (escritura Delta a escala) | mismo archivo |

Secuencial. Prueba: `tests/pipeline/test_team_style.py` (probabilidades suman 1, una fila por equipo-partido).
Criterios:
- `docs/styles.md` tiene una sección por estilo con métricas dominantes.
- Accuracy del clasificador en `docs/progress.md`; si < 70 % → anotada como limitación.

### Fase 4 — Gold
| # | Tarea | Agente | Archivos |
|---|---|---|---|
| 4.1 | `elo.py` (K=20, local +100, regresión 25 % a 1505, Pandas) | python-pro | `pipeline/gold/elo.py` |
| 4.2 | `features.py` (ventanas 5/10/20 `rowsBetween(-N,-1)`, descanso, rachas, arrastre + encogimiento) | data-engineer | `pipeline/gold/features.py` |
| 4.3 | `matchups.py` (self-join, `a_/b_/diff_/x_`, `a_won`) | data-engineer | `pipeline/gold/matchups.py` |
| 4.4 | `latest_team_features.py` + export Parquet | data-engineer | `pipeline/gold/latest_team_features.py` |
| 4.5 | `tests/test_no_leakage.py` | **principal** (verificación independiente de quien escribió features) | `tests/test_no_leakage.py` |

Paralelo: 4.1 ∥ 4.2; 4.3 tras ambos; 4.4 ∥ 4.5 tras 4.3. Pruebas unitarias: Elo a mano en 3 partidos; ventana excluye fila actual.
Criterios:
- `test_matchups_count`: `count(gold/matchups) == 2 * count(silver/games WHERE is_valid)`.
- `pytest tests/test_no_leakage.py` pasa.
- `test_matchups_columns_documented`: toda columna de matchups está en `data_dictionary.md` y ninguna es del mismo partido (lista negra: `pts`, `score*`, `won` salvo `a_won`, etc.).

### Fase 5 — Modelo
| # | Tarea | Agente | Archivos |
|---|---|---|---|
| 5.1 | `baselines.py` (local, Elo, logística básica) | ml-engineer | `ml/baselines.py` |
| 5.2 | `train.py` (GBT MLlib vs LightGBM en validación, simetría `p_a`) | ml-engineer | `ml/train.py` |
| 5.3 | `calibrate.py` (isotónica/Platt, ECE) | ml-engineer | `ml/calibrate.py` |
| 5.4 | `ablation.py` (con/sin `*_style_*`, `x_*`) | ml-engineer | `ml/ablation.py` |
| 5.5 | `explain.py` (SHAP global y por predicción) | ml-engineer | `ml/explain.py` |
| 5.6 | MLflow en todos los runs + `export.py` → `data/models/<version>/` | ml-engineer | `ml/export.py` |

Paralelo: 5.1 ∥ 5.2; 5.3/5.4/5.5 tras 5.2 (paralelas); 5.6 al final. Pruebas `tests/ml/`: simetría (`p(A,B)+p(B,A)==1`), ECE sobre caso conocido.
Criterios:
- `test_model_beats_elo`: log loss test < Elo (si falla: me detengo con la ablación documentada).
- `jq -e '.metrics | has("accuracy","log_loss","brier","roc_auc","ece")' data/models/*/metadata.json`.

### Fase 6 — Extracción incremental
| # | Tarea | Agente | Archivos |
|---|---|---|---|
| 6.1 | `extractor/client.py` (httpx async, Semaphore(3), pausa 0.6–1.5 s, tenacity, respaldo CDN) | python-pro | `extractor/client.py` |
| 6.2 | `daily.py` + `backfill.py` (idempotentes) | python-pro | `extractor/daily.py`, `extractor/backfill.py` |
| 6.3 | `merge_daily.py` (MERGE por `game_id`, recalcular gold de equipos que jugaron) | data-engineer | `pipeline/incremental/merge_daily.py` |
| 6.4 | `/api/v1/health` mínimo (necesario para el criterio 2) | fastapi-developer | `api/main.py` |
| 6.5 | Cron 06:00 America/Mexico_City (`dags/crontab`) + reentrenamiento semanal (promueve solo si mejora) | principal (cron) / ml-engineer (retrain) | `dags/crontab`, `ml/retrain.py` |
| 6.6 | (Opcional) Structured Streaming `availableNow` | data-engineer — solo si lo confirmas | — |

Paralelo: 6.1 → 6.2; 6.3 ∥ 6.1; 6.4 ∥ todo; 6.5 al final. Pruebas `tests/extractor/` con `httpx.MockTransport` (reintentos ante 429, idempotencia).
Criterios:
- `make daily && make daily` y `test_daily_idempotent` (conteos bronze iguales tras la 2ª corrida).
- `curl -s localhost:8000/api/v1/health | jq -r .features_as_of` == fecha del último partido en `silver/games`.

### Fase 7 — API
| # | Tarea | Agente | Archivos |
|---|---|---|---|
| 7.1 | `lifespan` (modelo, feature_list, SHAP, parquet), `config.py`, `schemas.py` | fastapi-developer | `api/main.py`, `api/config.py`, `api/schemas.py` |
| 7.2 | Routers §9 + servicios (`predictor`, `feature_cache`, `explainer`) y errores 404/422/503 | fastapi-developer | `api/routers/*`, `api/services/*` |
| 7.3 | `/admin/reload` con `X-API-Key` | fastapi-developer | `api/routers/admin.py` |
| 7.4 | `tests/api/` con TestClient (felices, errores, `p_a+p_b==1`) | fastapi-developer | `tests/api/*` |
| 7.5 | `api/Dockerfile` slim | docker-expert | `api/Dockerfile` |
| 7.6 | Prueba de carga con `hey` | principal | resultado en progress.md |

Paralelo: 7.1 → 7.2/7.3; 7.4 junto con 7.2; 7.5 ∥ 7.2; 7.6 al final.
Criterios:
- `curl -s localhost:8000/openapi.json | jq '.paths|keys'` lista los 9 endpoints, todos con `example`.
- `hey -n 2000 -c 20 -m POST -T application/json -d '<req>' localhost:8000/api/v1/predict` → p95 < 200 ms.
- `! grep -r pyspark api/` (sin resultados).
- Pendiente final (fuera de fases): reporte comparativo contra baselines.

---

## Paso 3 — Justo después de aprobar
1. `.Claude/docs/DEV_PLAN.md` = este plan (inventario + directivas ponytail + plan por fase con `- [ ]`).
2. `.Claude/docs/STATUS.md` con secciones fijas: Fase/tarea actual + estado (pendiente/en curso/probando/completa) · Último paso terminado · Siguiente paso exacto · Archivos tocados · Pruebas (pasan/fallan + comando) · Decisiones · Problemas abiertos.
3. `CLAUDE.md` en la raíz: instrucción de leer `.Claude/docs/STATUS.md` y `.Claude/docs/DEV_PLAN.md` al iniciar sesión y continuar desde el siguiente paso + lista de directivas ponytail.
4. Commit `fase-0: plan de desarrollo y documentación de seguimiento`.

## Paso 4 — Ejecución
Fase por fase según las convenciones de arriba; nunca avanzo con pruebas fallando o criterios sin cumplir; me detengo con alternativas si algo no se puede cumplir (p. ej. SportVU < 15 GB, stats.nba.com bloqueado); espero tu confirmación entre fases.

## Verificación
Cada fase cierra con: `make test` en verde, `make test-data` en verde para las pruebas de la fase, comandos de criterios arriba ejecutados y sus salidas copiadas a `.Claude/docs/phases/fase-N.md`, revisión `ponytail-review` aplicada, y `git tag fase-N`.

---

## Checklist de tareas
- Fase 0: - [x] 0.1 · - [x] 0.2 · - [x] 0.3 · - [x] 0.4 · - [x] 0.5 · - [x] revisión ponytail · - [x] criterios
- Fase 1: - [x] 1.1 · - [x] 1.2 · - [x] 1.3 · - [x] 1.4 · - [x] 1.5 · - [x] 1.6 · - [x] revisión ponytail · - [x] criterios
- Fase 2: - [ ] 2.1 · - [ ] 2.2 · - [ ] 2.3 · - [ ] 2.4 · - [ ] 2.5 · - [ ] revisión ponytail · - [ ] criterios
- Fase 3: - [ ] 3.1 · - [ ] 3.2 · - [ ] 3.3 · - [ ] 3.4 · - [ ] revisión ponytail · - [ ] criterios
- Fase 4: - [ ] 4.1 · - [ ] 4.2 · - [ ] 4.3 · - [ ] 4.4 · - [ ] 4.5 · - [ ] revisión ponytail · - [ ] criterios
- Fase 5: - [ ] 5.1 · - [ ] 5.2 · - [ ] 5.3 · - [ ] 5.4 · - [ ] 5.5 · - [ ] 5.6 · - [ ] revisión ponytail · - [ ] criterios
- Fase 6: - [ ] 6.1 · - [ ] 6.2 · - [ ] 6.3 · - [ ] 6.4 · - [ ] 6.5 · - [ ] 6.6 (opcional) · - [ ] revisión ponytail · - [ ] criterios
- Fase 7: - [ ] 7.1 · - [ ] 7.2 · - [ ] 7.3 · - [ ] 7.4 · - [ ] 7.5 · - [ ] 7.6 · - [ ] revisión ponytail · - [ ] criterios
