SHELL := /bin/bash
COMPOSE := docker compose
APP := $(COMPOSE) run --rm --no-deps ingestor

REAL_DAYS ?= 15
REAL_REPLAY_HOURS ?= 6
REAL_WORKERS ?= 2
REAL_DIR := data/real

.DEFAULT_GOAL := help

.PHONY: help env build data data-real real-check ib-check up up-ib up-replay demo down \
        restart ps logs logs-candles topics consume-ticks consume-velas consume-signals \
        test lint fmt backtest backtest-demo backtest-quick smoke recorded clean reset

help:
	@echo "forex-algo-platform"
	@echo ""
	@echo "  make data-real       descarga 15 días de velas + 6 h de ticks REALES"
	@echo "  make up              levanta IB Gateway paper + ingesta/ejecucion en IB"
	@echo "  make up-replay       levanta con replay de ticks REALES (sin credenciales IB)"
	@echo "  make demo            levanta la plataforma con datos sinteticos"
	@echo "  make down            detiene los contenedores"
	@echo "  make reset           borra contenedores, volumenes y estado (no los datos)"
	@echo "  make ps              estado de los servicios"
	@echo "  make logs            logs de todos los servicios"
	@echo "  make logs-candles    logs del job de Spark"
	@echo "  make topics          lista los topicos de Kafka"
	@echo "  make consume-velas   muestra 5 velas del topico velas"
	@echo "  make test            ejecuta pytest en el contenedor"
	@echo "  make lint            ejecuta ruff"
	@echo "  make backtest        walk-forward sobre datos reales (config/backtest.yaml)"
	@echo "  make backtest-demo   backtest simple sobre datos sinteticos"
	@echo "  make recorded        resume los Parquet historizados por el recorder"
	@echo "  make smoke           prueba end-to-end contra la plataforma levantada"
	@echo "  make data            regenera los CSV sinteticos (demo/CI)"
	@echo ""
	@echo "  Kafka UI:   http://localhost:8080"
	@echo "  Spark UI:   http://localhost:8081"

env:
	@test -f .env || (cp .env.example .env && echo "Creado .env a partir de .env.example")

build:
	$(COMPOSE) build

# --- datos -------------------------------------------------------------------
data: build
	$(APP) python scripts/gen_sample_data.py --out-dir data

data-real: build
	$(APP) python scripts/fetch_real_data.py \
		--mode both --days $(REAL_DAYS) --replay-hours $(REAL_REPLAY_HOURS) \
		--workers $(REAL_WORKERS) --out $(REAL_DIR)

real-check:
	@test -s $(REAL_DIR)/ticks_recent.csv || \
		(echo "ERROR: falta $(REAL_DIR)/ticks_recent.csv"; \
		 echo "Ejecuta 'make data-real' (datos reales) o 'make demo' (sintetico)."; exit 1)
	@test -s $(REAL_DIR)/candles/EURUSD_1m.csv || \
		(echo "ERROR: faltan velas reales en $(REAL_DIR)/candles/"; \
		 echo "Ejecuta 'make data-real'."; exit 1)

# --- plataforma --------------------------------------------------------------
ib-check:
	@user="$${TWS_USERID:-}"; pass="$${TWS_PASSWORD:-}"; \
	[ -n "$$user" ] || user=$$(sed -n 's/^TWS_USERID=//p' .env 2>/dev/null | tail -1); \
	[ -n "$$pass" ] || pass=$$(sed -n 's/^TWS_PASSWORD=//p' .env 2>/dev/null | tail -1); \
	if [ -z "$$user" ] || [ -z "$$pass" ]; then \
		echo "ERROR: 'make up' arranca IB Gateway paper y necesita credenciales demo."; \
		echo "  1. Crea/abre tu cuenta paper en IBKR Client Portal:"; \
		echo "     Settings > Account Configuration > Paper Trading Account"; \
		echo "  2. Rellena TWS_USERID, TWS_PASSWORD y VNC_SERVER_PASSWORD en .env"; \
		echo "  3. Vuelve a ejecutar 'make up'."; \
		echo "  Sin credenciales IB usa: make up-replay"; \
		exit 1; \
	fi

up: env ib-check
	INGEST_SOURCE=ib BROKER=ib IB_HOST=ib-gateway IB_PORT=4004 $(COMPOSE) --profile ib up -d --build

up-ib: up

up-replay: env real-check
	INGEST_SOURCE=replay BROKER=paper $(COMPOSE) up -d --build

demo: env data
	INGEST_SOURCE=sim $(COMPOSE) up -d --build

down:
	$(COMPOSE) --profile ib down

reset:
	$(COMPOSE) --profile ib down -v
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

# --- calidad -----------------------------------------------------------------
test: build
	$(APP) pytest

lint: build
	$(APP) ruff check src tests scripts

fmt: build
	$(APP) ruff format src tests scripts

# --- backtesting -------------------------------------------------------------
backtest: build real-check
	$(APP) python -m src.backtest.run --config config/backtest.yaml

backtest-demo: build
	$(APP) python -m src.backtest.run --config config/backtest.yaml \
		--data data/sample_candles.csv --symbol EURUSD --no-walk-forward

backtest-quick: build
	$(APP) python -m src.backtest.run --config config/backtest.yaml \
		--data data/sample_candles.csv --algo sma_bt --no-walk-forward

smoke: build
	$(APP) python scripts/smoke_test.py

recorded:
	@find data/recorded -name '*.parquet' -printf '%p %s bytes\n' 2>/dev/null | sort | tail -20
	@find data/recorded -name '*.parquet' 2>/dev/null | wc -l | xargs -I{} echo "{} ficheros Parquet"

clean:
	$(COMPOSE) down -v
	rm -rf results/* run/*.db run/KILL
