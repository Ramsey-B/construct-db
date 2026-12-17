#!/usr/bin/env python3
"""Local token file, REST Client private env, and artificial collection seed.

The token stays in gitignored files. This script never prints it.
"""

from __future__ import annotations

import json
import http.client
import os
import secrets
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENV_PATH = ROOT / ".local" / "collection.env"
PRIVATE_ENV = ROOT / "requests" / "http-client.private.env.json"
SEED_PATH = ROOT / "scripts" / "seed-data.json"


def load_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key] = value
    return values


def ensure_env() -> dict[str, str]:
    ENV_PATH.parent.mkdir(mode=0o700, exist_ok=True)
    if not ENV_PATH.exists():
        token = secrets.token_hex(32)
        ENV_PATH.write_text(
            "COLLECTION_API_TOKEN=%s\nLAKE_WAREHOUSE=collections_local\nCOLLECTION_API_PORT=8091\n" % token
        )
        ENV_PATH.chmod(0o600)
        print("created .local/collection.env", file=sys.stderr)
    values = load_env(ENV_PATH)
    token = values.get("COLLECTION_API_TOKEN", "")
    if len(token) < 24:
        raise SystemExit("COLLECTION_API_TOKEN in .local/collection.env must be at least 24 characters")
    port = os.environ.get("COLLECTION_API_PORT", values.get("COLLECTION_API_PORT", "8091"))
    PRIVATE_ENV.parent.mkdir(exist_ok=True)
    PRIVATE_ENV.write_text(
        json.dumps(
            {"local": {"host": "http://127.0.0.1:%s" % port, "token": token}},
            indent=2,
        )
        + "\n"
    )
    PRIVATE_ENV.chmod(0o600)
    print("updated requests/http-client.private.env.json", file=sys.stderr)
    return values


def endpoint(values: dict[str, str]) -> tuple[str, str]:
    port = os.environ.get("COLLECTION_API_PORT", values.get("COLLECTION_API_PORT", "8091"))
    return "http://127.0.0.1:%s" % port, values["COLLECTION_API_TOKEN"]


def request(host: str, token: str, method: str, path: str, body: bytes | None = None, operation: str = "") -> tuple[int, bytes]:
    req = urllib.request.Request(host + path, data=body, method=method)
    if token:
        req.add_header("Authorization", "Bearer " + token)
    if operation:
        req.add_header("Idempotency-Key", operation)
    if body is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=35) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as err:
        return err.code, err.read()


def wait() -> None:
    values = ensure_env()
    host, _ = endpoint(values)
    deadline = time.time() + 180
    while time.time() < deadline:
        try:
            status, _ = request(host, "", "GET", "/readyz")
        except (urllib.error.URLError, http.client.HTTPException, OSError):
            status = 0
        if status == 204:
            print("ready %s" % host)
            return
        time.sleep(2)
    raise SystemExit("collection API did not become ready at %s; check `make logs`" % host)


def wait_ui() -> None:
    values = ensure_env()
    port = os.environ.get("UI_PORT", values.get("UI_PORT", "8092"))
    host = "http://127.0.0.1:%s" % port
    deadline = time.time() + 180
    while time.time() < deadline:
        try:
            status, _ = request(host, "", "GET", "/readyz")
        except (urllib.error.URLError, http.client.HTTPException, OSError):
            status = 0
        if status == 204:
            print("UI ready %s" % host)
            return
        time.sleep(2)
    raise SystemExit("UI did not become ready at %s; check `docker compose logs ui`" % host)


def seed() -> None:
    values = ensure_env()
    host, token = endpoint(values)
    try:
        status, _ = request(host, "", "GET", "/readyz")
    except urllib.error.URLError as err:
        raise SystemExit("collection API is not reachable (%s). Run `make up` first." % err) from err
    if status != 204:
        raise SystemExit("collection API is not ready (HTTP %s). Run `make up` first." % status)
    collections = json.loads(SEED_PATH.read_text())
    for name, records in collections.items():
        after = []
        for record_id, document in records.items():
            raw = json.dumps(document, separators=(",", ":"), sort_keys=True).encode()
            path = "/v2/collections/%s/records/%s" % (
                urllib.parse.quote(name, safe=""),
                urllib.parse.quote(record_id, safe=""),
            )
            status, body = request(host, token, "POST", path + "/operations")
            if status != 201:
                raise SystemExit("issue %s/%s failed: %s %s" % (name, record_id, status, body.decode()))
            operation = json.loads(body)["operation_id"]
            status, body = request(host, token, "PUT", path, raw, operation)
            if status != 202:
                raise SystemExit("write %s/%s failed: %s %s" % (name, record_id, status, body.decode()))
            receipt = json.loads(body)
            after.append({"record_id": record_id, "operation_id": receipt["operation_id"]})
            print("admitted %s/%s revision %s" % (name, record_id, receipt["revision"]))
        wait_ready(host, token, name, after)
    print("seeded %s" % ", ".join("%s (%d)" % (name, len(records)) for name, records in collections.items()))


def wait_ready(host: str, token: str, name: str, after: list[dict[str, str]]) -> None:
    path = "/v2/collections/%s/schema" % urllib.parse.quote(name, safe="")
    payload = json.dumps({"after": after}).encode()
    deadline = time.time() + 90
    last = ""
    while time.time() < deadline:
        status, body = request(host, token, "POST", path, payload)
        last = body.decode(errors="replace")
        if status == 200:
            state = json.loads(body)
            if state.get("state") == "ready":
                print("schema ready %s generation %s records %s" % (name, state.get("generation"), state.get("records_seen")))
                return
        elif status not in (200, 409):
            raise SystemExit("schema %s failed: %s %s" % (name, status, last))
        time.sleep(0.5)
    raise SystemExit("schema %s did not become ready: %s" % (name, last[:500]))


def main() -> None:
    if len(sys.argv) != 2 or sys.argv[1] not in {"ensure-env", "wait", "wait-ui", "seed"}:
        raise SystemExit("usage: collection_local.py ensure-env|wait|wait-ui|seed")
    if sys.argv[1] == "ensure-env":
        ensure_env()
    elif sys.argv[1] == "wait":
        wait()
    elif sys.argv[1] == "wait-ui":
        wait_ui()
    else:
        seed()


if __name__ == "__main__":
    main()
