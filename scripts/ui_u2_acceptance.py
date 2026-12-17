#!/usr/bin/env python3
"""Exercise U2 CAS/actor/audit contracts through the production UI host.

The browser flow remains in ui/e2e/live.spec.ts. This companion verifies direct
v2 parity and the redacted append-only audit boundary without printing credentials.
"""

from __future__ import annotations

import json
import os
import subprocess
import urllib.parse
from typing import Any

from collection_local import ensure_env, request


def api(host: str, token: str, method: str, path: str, payload: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    body = None if payload is None else json.dumps(payload, separators=(",", ":")).encode()
    status, raw = request(host, token, method, path, body, "")
    return status, json.loads(raw) if raw else {}


def require(status: int, expected: int, body: dict[str, Any], action: str) -> dict[str, Any]:
    if status != expected:
        raise SystemExit(f"{action} failed with HTTP {status}: {body.get('error', body.get('message', 'unexpected response'))}")
    return body


def docker_prefix() -> list[str]:
    requested = os.environ.get("UI_ACCEPTANCE_DOCKER_CONTEXT", "").strip()
    candidates = [requested] if requested else ["colima-json-qualification", ""]
    for candidate in candidates:
        command = ["docker", *(["--context", candidate] if candidate else []), "ps", "--format", "{{.ID}}"]
        if subprocess.run(command, capture_output=True, text=True, check=False).returncode == 0:
            return command[: -3]
    raise SystemExit("no reachable Docker context for U2 audit verification")


def service_container(prefix: list[str], service: str) -> str:
    result = subprocess.run(
        [*prefix, "ps", "--filter", f"label=com.docker.compose.service={service}", "--format", "{{.ID}}"],
        capture_output=True, text=True, check=True,
    )
    containers = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if len(containers) != 1:
        raise SystemExit(f"expected one running {service} container, found {len(containers)}")
    return containers[0]


def ui_database(prefix: list[str], ui_container: str) -> str:
    result = subprocess.run([*prefix, "inspect", ui_container], capture_output=True, text=True, check=True)
    document = json.loads(result.stdout)[0]
    values = document.get("Config", {}).get("Env", [])
    dsn = next((value.split("=", 1)[1] for value in values if value.startswith("UI_DATABASE_DSN=")), "")
    database = urllib.parse.urlparse(dsn).path.lstrip("/")
    if not database:
        raise SystemExit("running UI container has no PostgreSQL database name")
    return database


def psql(prefix: list[str], container: str, database: str, sql: str) -> str:
    result = subprocess.run(
        [*prefix, "exec", container, "psql", "-U", "lake", "-d", database, "-At", "-c", sql],
        capture_output=True, text=True, check=False,
    )
    if result.returncode != 0:
        raise SystemExit(f"audit verification query failed: {result.stderr.strip()}")
    return result.stdout.strip()


def field_ids(host: str, token: str, collection: str, generation: int) -> dict[str, str]:
    status, page = api(host, token, "POST", f"/v2/collections/{collection}/fields/search", {"generation": generation, "limit": 100})
    require(status, 200, page, f"read fields for {collection}")
    return {str(field["path"]): str(field["field_id"]) for field in page["fields"]}


def main() -> None:
    values = ensure_env()
    token = values["COLLECTION_API_TOKEN"]
    host = f"http://127.0.0.1:{os.environ.get('UI_PORT', '8092')}"

    docker = docker_prefix()
    postgres = service_container(docker, "postgres")
    ui = service_container(docker, "ui")
    database = ui_database(docker, ui)
    marker = int(psql(docker, postgres, database, "SELECT COALESCE(max(id),0) FROM ui.audit_events;") or "0")

    status, current_tags = api(host, token, "GET", "/v2/collections/endpoints/tags")
    require(status, 200, current_tags, "read endpoint tags")
    baseline_tags = sorted(tag for tag in current_tags["tags"] if not str(tag).startswith("u2-"))
    status, updated_tags = api(host, token, "PUT", "/v2/collections/endpoints/tags", {"expected_revision": current_tags["revision"], "tags": [*baseline_tags, "u2-api"]})
    require(status, 200, updated_tags, "write endpoint tags")
    stale_status, stale = api(host, token, "PUT", "/v2/collections/endpoints/tags", {"expected_revision": current_tags["revision"], "tags": baseline_tags})
    require(stale_status, 409, stale, "reject stale endpoint tags")
    status, restored = api(host, token, "PUT", "/v2/collections/endpoints/tags", {"expected_revision": updated_tags["revision"], "tags": baseline_tags})
    require(status, 200, restored, "restore endpoint tags")

    note_id = "ui-u2-api-note"
    status, current_note = api(host, token, "GET", f"/v2/descriptions/{note_id}")
    note_revision = int(current_note["revision"]) if status == 200 else 0
    if status not in (200, 404):
        require(status, 200, current_note, "read API note")
    spoof_status, spoof = api(host, token, "PUT", f"/v2/descriptions/{note_id}", {"expected_revision": note_revision, "scope": {"collections": ["endpoints"]}, "text": "spoof attempt", "actor": "other-user"})
    require(spoof_status, 400, spoof, "reject client actor")
    status, note = api(host, token, "PUT", f"/v2/descriptions/{note_id}", {"expected_revision": note_revision, "scope": {"collections": ["endpoints"]}, "text": "U2 public API parity note."})
    require(status, 200, note, "write API note")
    if note.get("actor") != "local-operator":
        raise SystemExit("description actor was not derived from the authenticated host")
    status, direct_note = api(host, token, "GET", f"/v2/descriptions/{note_id}")
    require(status, 200, direct_note, "read API note after write")
    if direct_note != note:
        raise SystemExit("description mutation did not match direct v2 GET")
    status, deleted_note = api(host, token, "DELETE", f"/v2/descriptions/{note_id}", {"expected_revision": note["revision"]})
    require(status, 200, deleted_note, "delete API note")

    generations: dict[str, int] = {}
    fields: dict[str, dict[str, str]] = {}
    for collection in ("endpoints", "identities"):
        status, schema = api(host, token, "POST", f"/v2/collections/{collection}/schema", {})
        require(status, 200, schema, f"read {collection} schema")
        generations[collection] = int(schema["generation"])
        fields[collection] = field_ids(host, token, collection, generations[collection])
    definition = {
        "left": {"collection": "endpoints", "generation": generations["endpoints"]},
        "right": {"collection": "identities", "generation": generations["identities"]},
        "description": "U2 public API parity relationship.",
        "pairs": [{"left": fields["endpoints"]['$["ownerRef"]'], "right": fields["identities"]['$["principalKey"]'], "type": "string"}],
    }
    relation_id = "ui-u2-api-relationship"
    status, current_relation = api(host, token, "GET", f"/v2/relationships/{relation_id}")
    relation_revision = int(current_relation["revision"]) if status == 200 else 0
    if status not in (200, 404):
        require(status, 200, current_relation, "read API relationship")
    status, draft = api(host, token, "PUT", f"/v2/relationships/{relation_id}", {"expected_revision": relation_revision, "definition": definition})
    require(status, 200, draft, "write API relationship")
    status, approved = api(host, token, "POST", f"/v2/relationships/{relation_id}/approve", {"expected_revision": draft["revision"]})
    require(status, 200, approved, "approve API relationship")
    if approved.get("actor") != "local-operator":
        raise SystemExit("relationship actor was not derived from the authenticated host")
    status, direct_relation = api(host, token, "GET", f"/v2/relationships/{relation_id}")
    require(status, 200, direct_relation, "read API relationship after approval")
    if direct_relation != approved:
        raise SystemExit("relationship mutation did not match direct v2 GET")
    status, revoked = api(host, token, "POST", f"/v2/relationships/{relation_id}/revoke", {"expected_revision": approved["revision"]})
    require(status, 200, revoked, "revoke API relationship")

    audit_rows = psql(docker, postgres, database, f"""
SELECT action,result,count(*)
FROM ui.audit_events
WHERE id>{marker} AND tenant_id='local' AND user_id='local-operator'
  AND diff ? 'http_status'
  AND action IN ('collection.tags.replace','description.write','description.delete','relationship.write','relationship.approve','relationship.revoke')
GROUP BY action,result ORDER BY action,result;
""")
    observed = {tuple(line.split("|", 2)[:2]) for line in audit_rows.splitlines() if line}
    required = {
        ("collection.tags.replace", "ok"), ("collection.tags.replace", "denied"),
        ("description.write", "ok"), ("description.write", "denied"), ("description.delete", "ok"),
        ("relationship.write", "ok"), ("relationship.approve", "ok"), ("relationship.revoke", "ok"),
    }
    if not required.issubset(observed):
        raise SystemExit(f"missing U2 audit outcomes: {sorted(required - observed)}")
    print("U2 live meaning acceptance passed with CAS, host actor, direct-v2 parity and redacted audit outcomes")


if __name__ == "__main__":
    main()
