#!/usr/bin/env python3
"""Live U0 acceptance against Compose and an isolated PostgreSQL database.

The script owns only the `constructdb_ui_u0_acceptance` database. It never prints
the local bearer token and leaves the UI running against that separate database.
"""

from __future__ import annotations

import json
import os
import subprocess
import urllib.error
import urllib.request
from pathlib import Path

from collection_local import ensure_env


ROOT = Path(__file__).resolve().parents[1]
DATABASE = "constructdb_ui_u0_acceptance"


def compose_args() -> list[str]:
    args = [
        "docker",
        "compose",
        "-f",
        "tests/lakecontract/compose.yaml",
        "-f",
        "tests/lakecontract/compose.collections.yaml",
        "-f",
        "tests/lakecontract/compose.ui.yaml",
        "--profile",
        "collections",
        "--profile",
        "ui",
    ]
    if (ROOT / ".env").exists():
        args.extend(["--env-file", ".env"])
    args.extend(["--env-file", ".local/collection.env"])
    return args


def run(*args: str, env: dict[str, str] | None = None, input_text: str | None = None) -> None:
    subprocess.run(
        args,
        cwd=ROOT,
        env=env,
        input=input_text,
        text=True,
        check=True,
    )


def request_json(host: str, token: str, method: str, path: str, body: dict[str, object] | None = None) -> dict[str, object]:
    payload = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(host + path, data=payload, method=method)
    request.add_header("Authorization", "Bearer " + token)
    if payload is not None:
        request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            if response.status != 200:
                raise SystemExit(f"{method} {path} returned HTTP {response.status}")
            return json.loads(response.read())
    except urllib.error.HTTPError as error:
        raise SystemExit(f"{method} {path} returned HTTP {error.code}: {error.read()[:500]!r}") from error


def main() -> None:
    values = ensure_env()
    token = values["COLLECTION_API_TOKEN"]
    compose = compose_args()

    # The name is fixed and test-owned. Stopping UI releases its connection before
    # the clean-database gate; no lake/control database is touched.
    run(*compose, "stop", "ui")
    run(*compose, "exec", "-T", "postgres", "dropdb", "--if-exists", "--force", "-U", "lake", DATABASE)
    run(*compose, "exec", "-T", "postgres", "createdb", "-U", "lake", DATABASE)

    acceptance_env = os.environ.copy()
    acceptance_env["UI_DATABASE_DSN"] = f"postgres://lake:lake-local-test@postgres:5432/{DATABASE}?sslmode=disable"
    run(*compose, "up", "-d", "--force-recreate", "ui", env=acceptance_env)
    run("python3", "scripts/collection_local.py", "wait-ui")

    port = os.environ.get("UI_PORT", values.get("UI_PORT", "8092"))
    host = f"http://127.0.0.1:{port}"
    session = request_json(host, token, "GET", "/ui/session")
    if session != {"tenant_id": values.get("COLLECTION_API_TENANT", "local"), "user_id": os.environ.get("UI_USER_ID", "local-operator")}:
        raise SystemExit(f"unexpected token-derived UI session: {session!r}")
    page = request_json(host, token, "POST", "/v2/collections/search", {"limit": 1})
    if page.get("coverage") != "published_schemas_only" or page.get("freshness") != "unchecked" or not isinstance(page.get("collections"), list):
        raise SystemExit(f"unexpected proxied collection page: {page!r}")

    sql = r"""
DO $u0$
DECLARE
  migration_count integer;
BEGIN
  SELECT count(*) INTO migration_count FROM ui.schema_migrations WHERE version = 1;
  IF migration_count <> 1 THEN
    RAISE EXCEPTION 'UI migration version 1 is missing';
  END IF;

  INSERT INTO ui.dashboards (tenant_id,id,owner_user_id,name)
  VALUES ('u0-tenant-a','u0-dashboard','u0-user','U0 acceptance');
  BEGIN
    INSERT INTO ui.widgets (tenant_id,id,dashboard_id,name,component,queries,layout)
    VALUES ('u0-tenant-b','u0-widget','u0-dashboard','must fail','{}','[]','{}');
    RAISE EXCEPTION 'cross-tenant dashboard/widget insert was accepted';
  EXCEPTION WHEN foreign_key_violation THEN
    NULL;
  END;

  INSERT INTO ui.chat_threads (tenant_id,id,owner_user_id,title)
  VALUES ('u0-tenant-a','u0-thread','u0-user','U0 acceptance');
  BEGIN
    INSERT INTO ui.chat_messages (tenant_id,thread_id,role,content)
    VALUES ('u0-tenant-b','u0-thread','user','{}');
    RAISE EXCEPTION 'cross-tenant thread/message insert was accepted';
  EXCEPTION WHEN foreign_key_violation THEN
    NULL;
  END;
END
$u0$;
"""
    run(*compose, "exec", "-T", "postgres", "psql", "-v", "ON_ERROR_STOP=1", "-U", "lake", "-d", DATABASE, input_text=sql)
    print(f"U0 live acceptance passed at {host} using separate database {DATABASE}")


if __name__ == "__main__":
    main()
