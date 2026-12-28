"""Runs the Postman collection without Postman/newman (httpx only) and checks each request's expected status code.

    .venv/bin/python scripts/run_collection.py [--url http://localhost:18080] [--token dev-token]

Only the `pm.response.to.have.status(N)` expectation and the {{cursor}} variable are honoured; the rest of the Postman
test scripts (headers, body checks) are for Postman itself.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

import httpx

COLLECTION = Path(__file__).resolve().parents[1] / "postman" / "rice-insurance-db-service.postman_collection.json"


def walk(items):
    for it in items:
        if "item" in it:
            yield from walk(it["item"])
        else:
            yield it


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://localhost:18080")
    ap.add_argument("--token", default="dev-token")
    a = ap.parse_args()
    variables = {"baseUrl": a.url, "token": a.token, "cursor": ""}
    failed = 0
    with httpx.Client(timeout=120) as c:
        for it in walk(json.loads(COLLECTION.read_text())["item"]):
            r = it["request"]
            sub = lambda s: re.sub(r"\{\{(\w+)\}\}", lambda m: variables[m.group(1)], s)
            headers = {h["key"]: sub(h["value"]) for h in r["header"]}
            url = sub(r["url"]["raw"])
            body = sub(r["body"]["raw"]).encode() if "body" in r else None
            resp = c.request(r["method"], url, headers=headers, content=body)
            script = "\n".join(l for e in it.get("event", []) for l in e["script"]["exec"])
            want = re.search(r"to\.have\.status\((\d+)\)", script)
            if "pm.collectionVariables.set(\"cursor\"" in script and resp.status_code == 200:
                variables["cursor"] = resp.json()["next_cursor"] or ""
            ok = want is None or resp.status_code == int(want.group(1))
            failed += not ok
            print(f"{'ok  ' if ok else 'FAIL'} {resp.status_code} (want {want.group(1) if want else '-'}) {r['method']:4s} {it['name']}")
            if not ok:
                print("     ", resp.text[:300])
    print(f"\n{'all expectations met' if not failed else f'{failed} request(s) failed'}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
