"""Prometheus metrics. One registry per process; /metrics is scraped per replica (instance label comes from the scraper)."""
from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

REGISTRY = CollectorRegistry()

HTTP_REQUESTS = Counter("http_requests_total", "HTTP requests", ["method", "route", "status"], registry=REGISTRY)
HTTP_LATENCY = Histogram("http_request_seconds", "HTTP latency", ["route"], registry=REGISTRY,
                         buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60))
IN_FLIGHT = Gauge("http_in_flight_requests", "Requests being handled", registry=REGISTRY)
RUNS = Counter("ingest_runs_total", "Ingest runs", ["table", "mode", "status"], registry=REGISTRY)
ROWS = Counter("ingest_rows_total", "Rows by outcome", ["table", "outcome"], registry=REGISTRY)
RUN_SECONDS = Histogram("ingest_run_seconds", "Ingest run duration", ["table"], registry=REGISTRY,
                        buckets=(0.05, 0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300))
BREAKER_OPEN = Gauge("circuit_breaker_open", "1 when the breaker is not closed", ["name"], registry=REGISTRY)
BULKHEAD_IN_FLIGHT = Gauge("bulkhead_in_flight", "Holders of a bulkhead", ["name"], registry=REGISTRY)
BULKHEAD_WAITING = Gauge("bulkhead_waiting", "Callers waiting for a bulkhead", ["name"], registry=REGISTRY)
SHED = Counter("requests_shed_total", "Requests refused with 503 because the worker was at its in-flight limit", registry=REGISTRY)
