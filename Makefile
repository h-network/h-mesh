.PHONY: test test-offline

PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)

test:
	$(PYTHON) -m tools.run_tests

test-offline:
	$(PYTHON) -m tools.run_tests --offline
