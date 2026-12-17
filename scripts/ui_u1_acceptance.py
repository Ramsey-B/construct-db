#!/usr/bin/env python3
"""Seed and verify the live U1 schema-graph contract without exposing credentials.

The fixture is the repository's frozen security/commerce/research release corpus.
Writes are ordinary public-v2 operations; no database rows are inserted directly.
"""

from __future__ import annotations

import json
import urllib.parse
from pathlib import Path
from typing import Any

from collection_local import endpoint, ensure_env, request, wait_ready


ROOT = Path(__file__).resolve().parents[1]
DOMAINS = ("security", "commerce", "research")


def api(host: str, token: str, method: str, path: str, payload: dict[str, Any] | None = None, operation: str = "") -> tuple[int, dict[str, Any]]:
    body = None if payload is None else json.dumps(payload, separators=(",", ":")).encode()
    status, raw = request(host, token, method, path, body, operation)
    decoded = json.loads(raw) if raw else {}
    return status, decoded


def require(status: int, expected: int, body: dict[str, Any], action: str) -> dict[str, Any]:
    if status != expected:
        raise SystemExit(f"{action} failed with HTTP {status}: {body.get('error', 'unexpected response')}")
    return body


def load_fixtures() -> list[dict[str, Any]]:
    fixtures = []
    for domain in DOMAINS:
        path = ROOT / "tests" / "lakecontract" / "testdata" / f"questions-release-{domain}-v1.json"
        fixtures.append(json.loads(path.read_text()))
    return fixtures


def seed_collection(host: str, token: str, collection: str, records: dict[str, str]) -> int:
    after: list[dict[str, str]] = []
    for record_id, raw in records.items():
        base = "/v2/collections/%s/records/%s" % (urllib.parse.quote(collection, safe=""), urllib.parse.quote(record_id, safe=""))
        status, issued = api(host, token, "POST", base + "/operations")
        require(status, 201, issued, f"issue {collection}/{record_id}")
        operation = str(issued["operation_id"])
        status, response = request(host, token, "PUT", base, raw.encode(), operation)
        decoded = json.loads(response)
        require(status, 202, decoded, f"write {collection}/{record_id}")
        after.append({"record_id": record_id, "operation_id": str(decoded["operation_id"])})
    wait_ready(host, token, collection, after)
    status, schema = api(host, token, "POST", f"/v2/collections/{urllib.parse.quote(collection, safe='')}/schema", {})
    require(status, 200, schema, f"read schema {collection}")
    return int(schema["generation"])


def put_tags(host: str, token: str, collection: str, domain: str) -> None:
    path = f"/v2/collections/{urllib.parse.quote(collection, safe='')}/tags"
    status, current = api(host, token, "GET", path)
    require(status, 200, current, f"read tags {collection}")
    desired = sorted({domain, "u1-fixture"})
    if current.get("tags") == desired:
        return
    status, updated = api(host, token, "PUT", path, {"expected_revision": current["revision"], "tags": desired})
    require(status, 200, updated, f"write tags {collection}")


def field_ids(host: str, token: str, collection: str, generation: int) -> dict[str, str]:
    after = ""
    result: dict[str, str] = {}
    while True:
        payload: dict[str, Any] = {"generation": generation, "limit": 100}
        if after:
            payload["after_path"] = after
        status, page = api(host, token, "POST", f"/v2/collections/{urllib.parse.quote(collection, safe='')}/fields/search", payload)
        require(status, 200, page, f"read fields {collection}")
        for field in page["fields"]:
            result[str(field["path"])] = str(field["field_id"])
        after = str(page.get("next_path", ""))
        if not after:
            return result


def canonical_path(value: str) -> str:
    return value if value.startswith("$[") else '$["%s"]' % value


def relation_definition(spec: dict[str, Any], generations: dict[str, int], fields: dict[str, dict[str, str]]) -> dict[str, Any]:
    pairs = []
    for left, right in spec["pairs"]:
        left_path, right_path = canonical_path(left), canonical_path(right)
        if left_path not in fields[spec["left"]] or right_path not in fields[spec["right"]]:
            raise SystemExit(f"fixture relationship {spec['id']} references an unpublished field")
        pairs.append({"left": fields[spec["left"]][left_path], "right": fields[spec["right"]][right_path], "type": spec.get("type", "string")})
    definition: dict[str, Any] = {
        "left": {"collection": spec["left"], "generation": generations[spec["left"]]},
        "right": {"collection": spec["right"], "generation": generations[spec["right"]]},
        "description": f"{spec['id'].replace('-', ' ')} · frozen {spec['domain']} fixture",
        "pairs": pairs,
    }
    if spec.get("mode"):
        definition["key_mode"] = spec["mode"]
    return definition


def upsert_relation(host: str, token: str, relation_id: str, definition: dict[str, Any], approve: bool) -> None:
    path = f"/v2/relationships/{urllib.parse.quote(relation_id, safe='')}"
    status, current = api(host, token, "GET", path)
    if status == 404:
        revision = 0
    else:
        require(status, 200, current, f"read relationship {relation_id}")
        if current.get("definition") == definition and (current.get("state") == "approved" if approve else current.get("state") == "draft"):
            return
        revision = int(current["revision"])
    status, written = api(host, token, "PUT", path, {"expected_revision": revision, "definition": definition})
    require(status, 200, written, f"write relationship {relation_id}")
    if approve:
        status, approved = api(host, token, "POST", path + "/approve", {"expected_revision": written["revision"]})
        require(status, 200, approved, f"approve relationship {relation_id}")


def upsert_note(host: str, token: str, domain: str, collection: str) -> None:
    note_id = f"ui-u1-{domain}-{collection}"
    path = f"/v2/descriptions/{note_id}"
    text = f"{collection.replace('_', ' ').title()} in the frozen {domain} U1 catalog fixture."
    scope = {"collections": [collection]}
    status, current = api(host, token, "GET", path)
    if status == 404:
        revision = 0
    else:
        require(status, 200, current, f"read note {note_id}")
        if current.get("text") == text and current.get("scope") == scope and not current.get("deleted"):
            return
        revision = int(current["revision"])
    status, updated = api(host, token, "PUT", path, {"expected_revision": revision, "scope": scope, "text": text})
    require(status, 200, updated, f"write note {note_id}")


def verify(host: str, token: str, fixtures: list[dict[str, Any]]) -> None:
    for fixture in fixtures:
        domain = str(fixture["domain"]).split("_")[0]
        expected = sorted(fixture["records"])
        status, page = api(host, token, "POST", "/v2/collections/search", {"tags": [domain], "limit": 100})
        require(status, 200, page, f"search {domain} collections")
        actual = sorted(item["collection"] for item in page["collections"])
        if actual != expected:
            raise SystemExit(f"{domain} catalog mismatch: expected {expected}, got {actual}")
        for relation in fixture["relationships"]:
            status, edges = api(host, token, "POST", "/v2/relationships/search", {"collection": relation["left"], "limit": 100})
            require(status, 200, edges, f"search relationships for {relation['left']}")
            matches = [edge for edge in edges["relations"] if edge["id"] == relation["id"]]
            if len(matches) != 1 or matches[0]["state"] != "approved":
                raise SystemExit(f"approved relationship {relation['id']} missing from authoritative graph page")
    status, hypotheses = api(host, token, "POST", "/v2/relationships/search", {"collection": "researchers", "limit": 100})
    require(status, 200, hypotheses, "search draft hypothesis")
    if not any(edge["id"] == "ui-u1-research-flags" and edge["state"] == "draft" for edge in hypotheses["relations"]):
        raise SystemExit("draft relationship missing from unconfirmed graph contract")


def main() -> None:
    values = ensure_env()
    host, token = endpoint(values)
    fixtures = load_fixtures()
    generations: dict[str, int] = {}
    for fixture in fixtures:
        domain = str(fixture["domain"]).split("_")[0]
        for collection, records in fixture["records"].items():
            generations[collection] = seed_collection(host, token, collection, records)
            put_tags(host, token, collection, domain)
            upsert_note(host, token, domain, collection)

    fields = {collection: field_ids(host, token, collection, generation) for collection, generation in generations.items()}
    for fixture in fixtures:
        domain = str(fixture["domain"]).split("_")[0]
        for relation in fixture["relationships"]:
            spec = {**relation, "domain": domain}
            upsert_relation(host, token, str(relation["id"]), relation_definition(spec, generations, fields), approve=True)

    draft = {
        "id": "ui-u1-research-flags",
        "domain": "research",
        "left": "researchers",
        "right": "instruments",
        "pairs": [["active", "online"]],
        "type": "boolean",
    }
    upsert_relation(host, token, draft["id"], relation_definition(draft, generations, fields), approve=False)
    verify(host, token, fixtures)
    print("U1 live catalog acceptance passed for frozen security, commerce and research fixtures")


if __name__ == "__main__":
    main()
