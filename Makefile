COMPOSE = docker compose -f deploy/docker-compose.yml
PY = .venv/bin/python
N ?= 3

.PHONY: load-capacity load-capacity-up lb-restart help venv mock-up mock-down mock-reset seed up down scale ps logs test test-unit test-all load smoke

help:
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed 's/:.*##/\t/'

venv:                 ## dev virtualenv (.venv) with test dependencies
	python3 -m venv .venv && .venv/bin/pip install -q -r requirements-dev.txt

mock-up:              ## start ONLY the mock databases and their PgBouncers (rice :55432/:56432, platform :55433/:56433)
	$(COMPOSE) up -d --wait source-db platform-db pgbouncer-source pgbouncer-platform

mock-down:            ## stop the mock databases (data volumes are kept)
	$(COMPOSE) stop source-db platform-db

mock-reset:           ## DELETE both mock databases' data and recreate them from mock_db/*.sql (mock only)
	$(COMPOSE) down -v && $(MAKE) mock-up seed

seed:                 ## fill the mock rice DB (1500 plots x 3 provinces x 2 years, ~1% dirty rows)
	$(PY) scripts/seed_source.py --truncate --plots 1500 --dirty-ratio 0.01

up:                   ## whole stack: 2 DBs + N API replicas + nginx load balancer on :18080
	$(COMPOSE) up -d --build --scale api=$(N) && $(MAKE) --no-print-directory lb-restart

lb-restart:
	$(COMPOSE) restart lb

scale:                ## make scale N=5 : change the number of API replicas (restarts the balancer so it sees them)
	$(COMPOSE) up -d --scale api=$(N) --no-recreate && $(MAKE) --no-print-directory lb-restart

down:                 ## stop everything (data volumes are kept)
	$(COMPOSE) down

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=50 api lb

test-unit:            ## unit tests: no database, no network
	$(PY) -m pytest tests/unit

test-all:             ## unit + integration (integration needs `make mock-up seed`; skipped when the DBs are not there)
	REQUIRE_MOCK_DB=1 $(PY) -m pytest tests

test: test-unit

smoke:                ## ten calls through the load balancer: shows which replica answered each
	@for i in 1 2 3 4 5 6; do curl -s -o /dev/null -D - localhost:18080/health | grep -i x-instance; done

load:                 ## load test with the protections ON: shows the rate limiters answering 429 to one noisy client
	$(PY) scripts/load_test.py

load-capacity-up:    ## restart with rate limits OFF (for spike/ramp/soak); `make up` restores the protections
	RATE_LIMIT_PER_SECOND=0 NGINX_CONF=nginx.loadtest.conf $(MAKE) --no-print-directory up N=$(N)

load-capacity:        ## restart with rate limits off (nginx.loadtest.conf, RATE_LIMIT_PER_SECOND=0), load test, restore
	RATE_LIMIT_PER_SECOND=0 NGINX_CONF=nginx.loadtest.conf $(MAKE) --no-print-directory up N=$(N)
	$(PY) scripts/load_test.py; $(MAKE) --no-print-directory up N=$(N)
