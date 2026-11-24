# Todo corre en Docker: el host no tiene Python 3.11 / Java 17.
DC  = docker compose
RUN = $(DC) run --rm spark

.PHONY: setup smoke test test-data down

setup:  ## construye la imagen y levanta el clúster
	$(DC) build
	$(DC) up -d spark-master spark-worker-1 spark-worker-2 mlflow

smoke:  ## job de prueba Spark + Delta
	$(RUN) python -m pipeline.smoke

test:  ## pytest sin datos reales
	$(RUN) pytest -m "not data"

test-data:  ## pytest sobre el lakehouse real (K=filtro opcional)
	$(RUN) pytest -m data $(if $(K),-k $(K))

down:
	$(DC) down
