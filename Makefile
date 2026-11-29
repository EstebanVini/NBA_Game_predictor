# Todo corre en Docker: el host no tiene Python 3.11 / Java 17.
DC  = docker compose
RUN = $(DC) run --rm spark

.PHONY: setup smoke ingest test test-data

setup:  ## construye la imagen y levanta el clúster
	$(DC) build
	$(DC) up -d spark-master spark-worker-1 spark-worker-2 mlflow

smoke:  ## job de prueba Spark + Delta
	$(RUN) python -m pipeline.smoke

ingest:  ## Fase 1 completa (descarga y preprocesado son idempotentes)
	$(RUN) python -m pipeline.bronze.download
	$(RUN) python -m pipeline.bronze.preprocess_sportvu /data/raw/sportvu /data/raw/sportvu_jsonl 4
	for m in ingest_games ingest_pbp ingest_shots ingest_sportvu; do $(RUN) python -m pipeline.bronze.$$m || exit 1; done

test:  ## pytest sin datos reales
	$(RUN) pytest -m "not data"

test-data:  ## pytest sobre el lakehouse real (K=filtro opcional)
	$(RUN) pytest -m data $(if $(K),-k $(K))
