# Shortcuts for Linux and macOS. README.md lists the equivalent Windows commands.
PYTHON := .venv/bin/python
AS_OF ?= 2026-01-11T00:00:00Z
ROWS ?= 1000

.PHONY: setup generate run test lint dashboard benchmark

setup:
	python3.11 -m venv .venv
	$(PYTHON) -m pip install -e ".[dev,dashboard,benchmark]"

generate:
	$(PYTHON) -m reconspark generate --rows $(ROWS) --seed 42

run:
	$(PYTHON) -m reconspark run --mode full --as-of $(AS_OF)

test:
	$(PYTHON) -m pytest

lint:
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .

dashboard:
	$(PYTHON) -m streamlit run dashboard/app.py

# benchmarks/README.md describes how to prepare the input data.
benchmark:
	$(PYTHON) benchmarks/benchmark_storage.py
	$(PYTHON) benchmarks/benchmark_joins.py
	$(PYTHON) benchmarks/benchmark_pandas.py
	$(PYTHON) benchmarks/benchmark_gold.py
