SHELL := /bin/bash
COMPOSE := docker compose
APP := $(COMPOSE) run --rm --no-deps ingestor

.DEFAULT_GOAL := help

.PHONY: help init env build data up up-ib down restart ps logs logs-candles \
        topics consume-ticks consume-velas consume-signals test lint fmt backtest \
        backtest-quick smoke clean reset

help:
	@echo "forex-algo-platform"
	@echo ""
	@echo "  make init            crea .env, genera datos de ejemplo y construye imagenes"
	@echo "  make up              levanta toda la plataforma (simulador + broker paper)"
	@echo "  make up-ib           levanta con IB Gateway paper + ingesta/ejecucion en IB"
	@echo "  make down            detiene los contenedores"
	@echo "  make reset           borra contenedores, volumenes y estado (no los CSV)"
	@echo "  make ps              estado de los servicios"
	@echo "  make logs            logs de todos los servicios"
	@echo "  make logs-candles    logs del job de Spark"
	@echo "  make topics          lista los topicos de Kafka"
	@echo "  make consume-velas   muestra 5 velas del topico velas"
	@echo "  make test            ejecuta pytest en el contenedor"
	@echo "  make lint            ejecuta ruff"
	@echo "  make backtest        backtesting con config/backtest.yaml"
	@echo "  make smoke           prueba end-to-end contra la plataforma levantada"
	@echo "  make data            regenera los CSV sinteticos"
	@echo ""
	@echo "  Kafka UI:   http://localhost:8080"
	@echo "  Spark UI:   http://localhost:8081"

init: env data build

env:
	@test -f .env || (cp .env.example .env && echo "Creado .env a partir de .env.example")

build:
	$(COMPOSE) build

data: build
	$(APP) python scripts/gen_sample_data.py --out-dir data

up: env data
	$(COMPOSE) up -d --build

up-ib: env data
	INGEST_SOURCE=ib BROKER=ib IB_HOST=ib-gateway IB_PORT=4004 $(COMPOSE) --profile ib up -d --build

down:
	$(COMPOSE) down

reset:
	$(COMPOSE) down -v
	rm -f run/*.db run/KILL
	rm -rf results/*

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=120

logs-candles:
	$(COMPOSE) logs -f --tail=120 candles spark-master spark-worker

topics:
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

consume-ticks:
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ticks --from-beginning --max-messages 5

consume-velas:
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic velas --from-beginning --max-messages 5

consume-signals:
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic signals --from-beginning --max-messages 5

test: build
	$(APP) pytest

lint: build
	$(APP) ruff check src tests scripts

fmt: build
	$(APP) ruff format src tests scripts

backtest: build
	$(APP) python -m src.backtest.run --config config/backtest.yaml

backtest-quick: build
	$(APP) python -m src.backtest.run --config config/backtest.yaml --data data/sample_candles.csv --algo sma_bt

smoke: build
	$(APP) python scripts/smoke_test.py

clean:
	$(COMPOSE) down -v
	rm -rf results/* run/*.db run/KILL
