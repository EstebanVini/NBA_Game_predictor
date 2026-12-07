# Todo corre en Docker: el host no tiene Python 3.11 / Java 17.
DC  = docker compose
RUN = $(DC) run --rm spark

# Dataproc (GCP): el clúster se crea a mano, ver docs/progress.md "Despliegue en Dataproc"
GCP_CLUSTER ?= nba-spark
GCP_REGION  ?= us-central1
GCP_ROOT    ?= gs://elbucketdelaclasedeesteban/nba

.PHONY: setup smoke test test-data gcp-submit gcp-smoke gcp-ingest gcp-silver gcp-gold api

gcp-submit:  ## corre JOB=pipeline.x [ARGS="..."] en Dataproc con DATA_ROOT=GCP_ROOT
	@test -n "$(JOB)" || (echo "falta JOB=pipeline.modulo" && exit 1)
	mkdir -p build && rm -f build/code.zip
	python3 -m zipfile -c build/code.zip pipeline conf
	gcloud dataproc jobs submit pyspark pipeline/gcp.py \
	  --cluster=$(GCP_CLUSTER) --region=$(GCP_REGION) --py-files=build/code.zip \
	  --properties=spark.jars.packages=io.delta:delta-spark_2.12:3.2.1 \
	  -- $(GCP_ROOT) $(JOB) $(ARGS)

gcp-smoke:  ## job de prueba Spark + Delta sobre GCS
	$(MAKE) gcp-submit JOB=pipeline.smoke

setup:  ## construye la imagen y levanta el clúster
	$(DC) build
	$(DC) up -d spark-master spark-worker-1 spark-worker-2

smoke:  ## job de prueba Spark + Delta
	$(RUN) python -m pipeline.smoke

test:  ## pytest sin datos reales
	$(RUN) pytest -m "not data"

test-data:  ## pytest sobre el lakehouse real (K=filtro opcional)
	$(RUN) pytest -m data $(if $(K),-k $(K))

gcp-ingest:  ## Fase 1 en Dataproc: crudos de gs://…/raw -> bronze
	for j in ingest_games ingest_nba_data ingest_sportvu; do $(MAKE) gcp-submit JOB=pipeline.bronze.$$j || exit 1; done

gcp-silver:  ## Fase 2 en Dataproc: bronze -> silver + reporte de calidad
	for j in silver.games_clean silver.team_game silver.tracking_team_game; do $(MAKE) gcp-submit JOB=pipeline.$$j || exit 1; done
	$(MAKE) gcp-submit JOB=pipeline.common.quality ARGS=silver

gcp-gold:  ## Fases 4-5 en Dataproc: gold + modelo + exportación a gs://…/models/v1
	$(MAKE) gcp-submit JOB=pipeline.gold.features
	$(MAKE) gcp-submit JOB=pipeline.gold.model

api:  ## API + página en http://localhost:8000 (requiere data/models/v1/{model,teams}.json del bucket)
	python3 -m uvicorn api.main:app --port 8000
