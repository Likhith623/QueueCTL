.PHONY: test install

PYTHON := .venv/bin/python
PYTEST := .venv/bin/pytest

install:
	python3 -m venv .venv
	$(PYTHON) -m pip install pytest -q

test:
	$(PYTEST) tests/ -v
