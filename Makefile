# ---------------------------------------------------------------------------
# Real-Time Crypto Sentiment Analyzer — Makefile
# ---------------------------------------------------------------------------

.PHONY: help install run-producer run-pipeline-local test

# ---------------------------------------------------------------------------
# Variables (with defaults)
# ---------------------------------------------------------------------------
PROJECT      ?= my-gcp-project
TOPIC        ?= crypto-sentiment
RATE         ?= 0.5
SUBSCRIPTION ?= projects/$(PROJECT)/subscriptions/crypto-sentiment-sub
TABLE        ?= $(PROJECT):crypto_sentiment.sentiment_results

# ---------------------------------------------------------------------------
# Targets
# ---------------------------------------------------------------------------

help:
	@echo "Usage:"
	@echo "  make install              — install Python dependencies"
	@echo "  make run-producer         — run the Pub/Sub producer"
	@echo "  make run-pipeline-local   — run the Dataflow pipeline locally (DirectRunner)"
	@echo "  make test                 — run unit tests"
	@echo ""
	@echo "Variables (with defaults):"
	@echo "  PROJECT=$(PROJECT)"
	@echo "  TOPIC=$(TOPIC)"
	@echo "  RATE=$(RATE)"
	@echo "  SUBSCRIPTION=$(SUBSCRIPTION)"
	@echo "  TABLE=$(TABLE)"

install:
	pip install -r requirements.txt

run-producer:
	python scripts/producer.py --project $(PROJECT) --topic $(TOPIC) --rate $(RATE)

run-pipeline-local:
	python scripts/sentiment_pipeline.py --runner DirectRunner --project $(PROJECT) --input-subscription $(SUBSCRIPTION) --output-table $(TABLE) --streaming

test:
	python -m pytest tests/ -v
