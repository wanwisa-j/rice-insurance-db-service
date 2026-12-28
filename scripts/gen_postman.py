"""Generates postman/rice-insurance-db-service.postman_collection.json (+ environment). Re-run after changing the API.

    python3 scripts/gen_postman.py

Import both files into Postman. Every request has a test script, so the Collection Runner (or `newman run`) is also a
regression check; run the 'Weird requests' folder to see each guard answer.
"""
from __future__ import annotations

import json
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "postman"
PROV = "อ่างทอง"


def req(name, method, path, body=None, tests=None, auth=True, desc="", params=None, headers=None):
    h = [{"key": "Content-Type", "value": "application/json"}] if body is not None else []
    if auth:
        h.append({"key": "X-Service-Token", "value": "{{token}}"})
    h += headers or []
    url = {"raw": "{{baseUrl}}" + path, "host": ["{{baseUrl}}"], "path": [p for p in path.lstrip("/").split("?")[0].split("/")]}
    if params:
        url["query"] = [{"key": k, "value": v} for k, v in params.items()]
        url["raw"] += "?" + "&".join(f"{k}={v}" for k, v in params.items())
    item = {"name": name, "request": {"method": method, "header": h, "url": url, "description": desc}}
    if body is not None:
        item["request"]["body"] = {"mode": "raw", "raw": body if isinstance(body, str) else json.dumps(body, ensure_ascii=False, indent=2),
                                   "options": {"raw": {"language": "json"}}}
    if tests:
        item["event"] = [{"listen": "test", "script": {"type": "text/javascript", "exec": tests}}]
    return item


def status(code, extra=None):
    lines = [f'pm.test("status is {code}", () => pm.response.to.have.status({code}));']
    return lines + (extra or [])


def err(code):
    return [f'pm.test("error code is {code}", () => pm.expect(pm.response.json().error.code).to.eql("{code}"));']


def sync(table, **kw):
    b = {"year_ad": "2026", "province_name": PROV, "dry_run": True}
    b.update(kw)
    return b


folders = [
    ("1 · Ops (no token needed)", [
        req("health - which replica answered?", "GET", "/health", auth=False, tests=status(200, [
            'pm.test("X-Instance header present (changes between sends = load balancing)", () => pm.expect(pm.response.headers.get("X-Instance")).to.be.ok);']),
            desc="Send this many times (or use the Runner with 30 iterations): X-Instance rotates over the replicas."),
        req("ready - both databases", "GET", "/ready", auth=False, tests=status(200)),
        req("metrics", "GET", "/metrics", auth=False, tests=status(200)),
    ]),
    ("2 · Discover", [
        req("tables - keys, scope, what is allowed", "GET", "/api/v1/tables", tests=status(200, [
            'pm.test("10 tables", () => pm.expect(pm.response.json().tables.length).to.eql(10));'])),
        req("compare - rows on both sides", "GET", "/api/v1/tables/agriculturist_registration/compare",
            params={"year_ad": "2026", "province_name": PROV}, tests=status(200)),
    ]),
    ("3 · Sync rice DB -> platform", [
        req("DRY RUN registration (default, writes nothing)", "POST", "/api/v1/sync/agriculturist_registration", sync("r"),
            tests=status(200, ['pm.test("dry_run", () => pm.expect(pm.response.json().dry_run).to.eql(true));',
                               'pm.test("dirty rows are reported, not written", () => pm.expect(pm.response.json().rejected).to.be.above(0));'])),
        req("REAL upsert registration", "POST", "/api/v1/sync/agriculturist_registration", sync("r", dry_run=False),
            desc="Needs ALLOW_DB_WRITE=1 on the server (mock stack has it). Run twice: the second run reports unchanged, not updated.",
            tests=status(200, ['pm.test("no failures", () => pm.expect(pm.response.json().refused_by_platform).to.eql(0));'])),
        req("REAL upsert drought_plots (parent) then children", "POST", "/api/v1/sync/drought_plots", sync("d", dry_run=False), tests=status(200)),
        req("REAL upsert drought_summary", "POST", "/api/v1/sync/drought_summary", sync("d", dry_run=False), tests=status(200)),
        req("insert only (leaves existing rows alone)", "POST", "/api/v1/sync/agriculturist_registration", sync("r", dry_run=False, mode="insert"), tests=status(200)),
        req("paged: 200 rows then resume with next_cursor", "POST", "/api/v1/sync/agriculturist_registration",
            sync("r", batch_size=100, max_rows=200), tests=status(200, [
                'pm.test("cursor handed back", () => { const j = pm.response.json(); pm.expect(j.truncated).to.eql(true); pm.collectionVariables.set("cursor", j.next_cursor); });'])),
        req("resume from {{cursor}}", "POST", "/api/v1/sync/agriculturist_registration",
            sync("r", cursor="{{cursor}}"), tests=status(200)),
        req("MIRROR dry run (upsert + would_delete, guarded)", "POST", "/api/v1/sync/agriculturist_registration", sync("r", mode="mirror"),
            tests=status(200, ['pm.test("would_delete reported", () => pm.expect(pm.response.json()).to.have.property("would_delete"));'])),
        req("rnr (no province column)", "POST", "/api/v1/sync/rnr", {"year_ad": "2026", "dry_run": True}, tests=status(200)),
    ]),
    ("4 · Direct rows", [
        req("upsert one row", "POST", "/api/v1/tables/agriculturist_registration/upsert", {
            "year_ad": "2026", "province_name": PROV, "dry_run": True,
            "rows": [{"activity_id": "2609999901", "year_ad": "2026", "province_name": PROV, "plantation_date": "2026-06-01",
                      "produce_date": "2026-10-01", "geometry_type": "parcel",
                      "geom": "MULTIPOLYGON(((100.45 14.59,100.451 14.59,100.451 14.591,100.45 14.591,100.45 14.59)))"}]},
            tests=status(200), desc="dry_run is true; set false to write."),
        req("delete by key (explicit)", "POST", "/api/v1/tables/agriculturist_registration/delete", {
            "year_ad": "2026", "province_name": PROV, "dry_run": True,
            "keys": [{"year_ad": "2026", "province_name": PROV, "activity_id": "2609999901"}]}, tests=status(200)),
        req("delete on an append-only table", "POST", "/api/v1/tables/public_status_history/delete", {
            "year_ad": "2026", "province_name": PROV, "dry_run": True, "keys": [{"x": 1}]}, tests=status(422, err("guard_rejected"))),
    ]),
    ("5 · Weird requests (each must be refused)", [
        req("YEAR 2027 (not yet)", "POST", "/api/v1/sync/agriculturist_registration", sync("r", year_ad="2027"), tests=status(422, err("invalid_request"))),
        req("year 1999", "POST", "/api/v1/sync/agriculturist_registration", sync("r", year_ad="1999"), tests=status(422)),
        req("year as text", "POST", "/api/v1/sync/agriculturist_registration", sync("r", year_ad="abcd"), tests=status(422)),
        req("year with SQL", "POST", "/api/v1/sync/agriculturist_registration", sync("r", year_ad="2026'; DROP TABLE rnr;--"), tests=status(422)),
        req("province with SQL", "POST", "/api/v1/sync/agriculturist_registration", sync("r", province_name="'; DROP TABLE rnr;--"), tests=status(422)),
        req("province with NUL byte", "POST", "/api/v1/sync/agriculturist_registration", sync("r", province_name="a\u0000b"), tests=status(422)),
        req("province 500 chars", "POST", "/api/v1/sync/agriculturist_registration", sync("r", province_name="ก" * 500), tests=status(422)),
        req("province missing", "POST", "/api/v1/sync/agriculturist_registration", {"year_ad": "2026"}, tests=status(422)),
        req("unknown table", "POST", "/api/v1/sync/pg_user", sync("r"), tests=status(404)),
        req("unknown field", "POST", "/api/v1/sync/agriculturist_registration", sync("r", surprise=1), tests=status(422)),
        req("bad mode", "POST", "/api/v1/sync/agriculturist_registration", sync("r", mode="truncate"), tests=status(422)),
        req("negative max_rows", "POST", "/api/v1/sync/agriculturist_registration", sync("r", max_rows=-1), tests=status(422)),
        req("forged cursor", "POST", "/api/v1/sync/agriculturist_registration", sync("r", cursor="Zm9yZ2Vk"), tests=status(422)),
        req("broken JSON", "POST", "/api/v1/sync/agriculturist_registration", "{not json", tests=status(422, err("invalid_request"))),
        req("JSON array instead of object", "POST", "/api/v1/sync/agriculturist_registration", "[]", tests=status(422)),
        req("row for another year inside a payload", "POST", "/api/v1/tables/agriculturist_registration/upsert", {
            "year_ad": "2026", "province_name": PROV, "dry_run": True,
            "rows": [{"activity_id": "1", "year_ad": "2027", "province_name": PROV}]}, tests=status(422)),
        req("flood percent 150 and NaN-ish values", "POST", "/api/v1/tables/flood_observations/upsert", {
            "year_ad": "2026", "province_name": PROV, "dry_run": True,
            "rows": [{"activity_id": "1", "year_ad": "2026", "province_name": PROV, "flood_date": "2026-08-01", "flood_percent": 150}]}, tests=status(422)),
        req("polygon outside Thailand / lat-lon swapped", "POST", "/api/v1/tables/agriculturist_registration/upsert", {
            "year_ad": "2026", "province_name": PROV, "dry_run": True,
            "rows": [{"activity_id": "1", "year_ad": "2026", "province_name": PROV,
                      "geom": "MULTIPOLYGON(((14.59 100.45,14.591 100.45,14.591 100.451,14.59 100.451,14.59 100.45)))"}]}, tests=status(422)),
        req("no token", "GET", "/api/v1/tables", auth=False, tests=status(401, err("unauthorized"))),
        req("wrong token", "GET", "/api/v1/tables", auth=False, headers=[{"key": "X-Service-Token", "value": "nope"}], tests=status(401)),
    ]),
]

collection = {
    "info": {"name": "rice-insurance-db-service", "schema": "https://schema.getpostman.com/json/collection/v2.1.0/collection.json",
             "description": "Mock stack: rice DB -> service -> platform DB. Start it with `make up`; base URL is the nginx load balancer."},
    "variable": [{"key": "cursor", "value": ""}],
    "item": [{"name": n, "item": items} for n, items in folders],
}
environment = {"name": "rice-ingest local (mock)", "values": [
    {"key": "baseUrl", "value": "http://localhost:18080", "enabled": True},
    {"key": "token", "value": "dev-token", "enabled": True}], "_postman_variable_scope": "environment"}

OUT.mkdir(exist_ok=True)
(OUT / "rice-insurance-db-service.postman_collection.json").write_text(json.dumps(collection, ensure_ascii=False, indent=2))
(OUT / "rice-ingest-local.postman_environment.json").write_text(json.dumps(environment, indent=2))
print("wrote", OUT)
