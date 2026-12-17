#!/usr/bin/env python3
"""Exercise the U3 chat runtime through the production UI host.

The deterministic provider is a qualification fixture. Exact question results
still come from the ordinary collection API and its DuckDB/Iceberg execution.
"""

from __future__ import annotations

import json
import os
import time
from typing import Any

from collection_local import ensure_env, request
from ui_u1_acceptance import seed_collection


def api(host: str, token: str, method: str, path: str, payload: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    body = None if payload is None else json.dumps(payload, separators=(",", ":")).encode()
    status, raw = request(host, token, method, path, body, "")
    return status, json.loads(raw) if raw else {}


def require(status: int, expected: int, body: dict[str, Any], action: str) -> dict[str, Any]:
    if status != expected:
        raise SystemExit(f"{action} failed with HTTP {status}: {body.get('code', body.get('error', body.get('message', 'unexpected response')))}")
    return body


def turn(host: str, token: str, thread: str, content: str, context: dict[str, Any], model: str = "auto") -> list[dict[str, Any]]:
    body = json.dumps({"content": content, "context": context, "model": model, "effort": "auto"}, separators=(",", ":")).encode()
    status, raw = request(host, token, "POST", f"/ui/threads/{thread}/turns", body, "")
    if status != 200:
        decoded = json.loads(raw) if raw else {}
        raise SystemExit(f"chat turn failed with HTTP {status}: {decoded.get('code', 'unexpected response')}")
    events = [json.loads(line) for line in raw.decode().splitlines() if line.strip()]
    sequences = [event.get("sequence") for event in events]
    if sequences != list(range(len(events))) or not events or events[-1].get("kind") != "done":
        raise SystemExit("chat stream was not ordered and terminal")
    return events


def text(events: list[dict[str, Any]]) -> str:
    return "".join(str(event.get("text", "")) for event in events if event.get("kind") == "text_delta")


def main() -> None:
    values = ensure_env()
    token = values["COLLECTION_API_TOKEN"]
    host = f"http://127.0.0.1:{os.environ.get('UI_PORT', '8092')}"

    models: dict[str, Any] = {}
    for _ in range(30):
        status, models = api(host, token, "GET", "/ui/models")
        if status == 200 and any(model.get("logical_id") == "ui-fixture-agent" for model in models.get("models", [])):
            break
        time.sleep(0.25)
    else:
        raise SystemExit("configured qualification model was not discovered live")

    status, schema = api(host, token, "POST", "/v2/collections/endpoints/schema", {})
    require(status, 200, schema, "read endpoint schema")
    generation = int(schema["generation"])
    seed_collection(host, token, "software", {"agent": '{"name":"ConstructDB Agent","category":"inventory"}'})

    context = {
        "version": "ui-context-v1",
        "route": "/",
        "search": {"collection": "endpoints", "edges": "unconfirmed"},
        "selected_collection_id": "endpoints",
        "edge_filter": "unconfirmed",
        "visible_node_ids": ["endpoints", "identities", "software"],
        "in_view": {
            "schema": {"id": "endpoints", "name": "endpoints", "kind": "collection", "generation": generation},
            "visible_collection_ids": ["endpoints", "identities", "software"],
            "visible_widgets": [],
        },
        "focus": {"kind": "collection", "card": {"id": "endpoints", "name": "endpoints", "kind": "collection", "generation": generation}},
    }

    status, thread_a = api(host, token, "POST", "/ui/threads", {"title": "U3 screen-aware acceptance A"})
    require(status, 201, thread_a, "create thread A")
    thread_a_id = str(thread_a["id"])

    looking = turn(host, token, thread_a_id, "what am I looking at?", context)
    looking_text = text(looking)
    if "endpoints" not in looking_text or f"generation {generation}" not in looking_text or "unconfirmed" not in looking_text:
        raise SystemExit("ambient screen context was not reflected in the answer")

    fields = turn(host, token, thread_a_id, "what fields does this have?", context)
    if "endpoints" not in text(fields) or not any(event.get("tool") == "search_fields" for event in fields):
        raise SystemExit("implicit collection field lookup did not use the selected schema")

    counted = turn(host, token, thread_a_id, "How many endpoints are there?", context)
    question_events = [event for event in counted if event.get("tool") == "ask_constructdb" and event.get("kind") == "tool_finished"]
    if len(question_events) != 1:
        raise SystemExit("ask_constructdb did not produce one exact tool result")
    payload = question_events[0].get("payload", {})
    if payload.get("status") != "answered" or payload.get("result", {}).get("count") != 4:
        raise SystemExit(f"ConstructDB exact count mismatch: {payload.get('result')}")

    opened = turn(host, token, thread_a_id, "Open the software collection", context)
    commands = [event.get("command", {}) for event in opened if event.get("kind") == "ui_command"]
    if len(commands) != 1 or commands[0].get("kind") != "select_collection" or commands[0].get("id") != "software":
        raise SystemExit("software navigation did not emit the typed selection command")

    invalid_status, invalid = api(host, token, "POST", f"/ui/threads/{thread_a_id}/turns", {"content": "hello", "context": context, "model": "retired-model", "effort": "auto"})
    require(invalid_status, 409, invalid, "fail closed for unusable named model")

    status, before_switch = api(host, token, "GET", f"/ui/threads/{thread_a_id}")
    require(status, 200, before_switch, "read thread A")
    transcript_a = before_switch["messages"]
    if len(transcript_a) != 8 or before_switch["usage"]["prompt_tokens"] <= 0 or before_switch["usage"]["completion_tokens"] <= 0:
        raise SystemExit("thread A transcript or usage totals were not durably recorded")

    status, thread_b = api(host, token, "POST", "/ui/threads", {"title": "U3 screen-aware acceptance B"})
    require(status, 201, thread_b, "create thread B")
    turn(host, token, str(thread_b["id"]), "what am I looking at?", context)
    status, after_switch = api(host, token, "GET", f"/ui/threads/{thread_a_id}")
    require(status, 200, after_switch, "reopen thread A")
    if after_switch["messages"] != transcript_a:
        raise SystemExit("thread A transcript changed after using thread B")

    status, renamed = api(host, token, "PATCH", f"/ui/threads/{thread_a_id}", {"expected_revision": after_switch["thread"]["revision"], "title": "U3 accepted chat"})
    require(status, 200, renamed, "rename thread A")
    status, _ = api(host, token, "DELETE", f"/ui/threads/{thread_b['id']}", {"expected_revision": thread_b["revision"] + 1})
    if status not in (204,):
        raise SystemExit(f"delete thread B failed with HTTP {status}")

    print("U3 live chat acceptance passed with screen context, commands, exact questions, durable threads, discovery and usage")


if __name__ == "__main__":
    main()
