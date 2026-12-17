#!/usr/bin/env python3
"""Exercise U5 result-bound, persisted in-chat widgets through the live host."""

from __future__ import annotations

import os
import time
from typing import Any

from collection_local import ensure_env
from ui_u3_acceptance import api, require, text, turn


def widget(events: list[dict[str, Any]]) -> dict[str, Any]:
    widgets = [event.get("payload", {}) for event in events if event.get("kind") == "widget"]
    if len(widgets) != 1:
        raise SystemExit(f"expected one bound widget, got {len(widgets)}")
    return widgets[0]


def exact_groups(bound: dict[str, Any], measure: str) -> list[tuple[Any, Any]]:
    exact = bound.get("data", {}).get("exact_result", {}).get("groups", [])
    return [(group.get("keys", [{}])[0].get("value"), group.get(measure)) for group in exact]


def bound_groups(bound: dict[str, Any], measure: str) -> list[tuple[Any, Any]]:
    return [(row.get("group_1"), row.get(measure)) for row in bound.get("data", {}).get("rows", [])]


def context_for(host: str, token: str, collection: str) -> dict[str, Any]:
    status, schema = api(host, token, "POST", f"/v2/collections/{collection}/schema", {})
    require(status, 200, schema, f"read {collection} schema")
    generation = int(schema["generation"])
    return {
        "version": "ui-context-v1",
        "route": "/",
        "search": {"collection": collection, "edges": "all"},
        "selected_collection_id": collection,
        "edge_filter": "all",
        "visible_node_ids": ["endpoints", "identities", "software"],
        "in_view": {
            "schema": {"id": collection, "name": collection, "kind": "collection", "generation": generation},
            "visible_collection_ids": ["endpoints", "identities", "software"],
            "visible_widgets": [],
        },
        "focus": {"kind": "collection", "card": {"id": collection, "name": collection, "kind": "collection", "generation": generation}},
    }


def main() -> None:
    values = ensure_env()
    token = values["COLLECTION_API_TOKEN"]
    host = f"http://127.0.0.1:{os.environ.get('UI_PORT', '8092')}"
    for _ in range(30):
        status, models = api(host, token, "GET", "/ui/models")
        if status == 200 and any(model.get("logical_id") == "ui-fixture-agent" for model in models.get("models", [])):
            break
        time.sleep(0.25)
    else:
        raise SystemExit("configured U5 qualification model was not discovered live")

    endpoint_context = context_for(host, token, "endpoints")
    identity_context = context_for(host, token, "identities")
    status, created = api(host, token, "POST", "/ui/threads", {"title": "U5 widget acceptance"})
    require(status, 201, created, "create U5 thread")
    thread_id = str(created["id"])

    pie_events = turn(host, token, thread_id, "Show endpoint count by platform as a pie chart", endpoint_context)
    pie = widget(pie_events)
    if pie.get("component", {}).get("kind") != "pie" or exact_groups(pie, "count") != bound_groups(pie, "count"):
        raise SystemExit("grouped count widget did not exactly bind its ConstructDB JSON")
    ask_results = [event for event in pie_events if event.get("kind") == "tool_finished" and event.get("tool") == "ask_constructdb"]
    if len(ask_results) != 1 or pie.get("result_id") != ask_results[0].get("result_id"):
        raise SystemExit("widget was not bound to the host-issued ConstructDB result id")
    request_keys = set(pie.get("query", {}).get("request", {}))
    if not request_keys.issubset({"question", "scope", "limits", "follow_up", "retain_snapshot", "discover", "clarification_resolution"}) or "needed_shape" in request_keys:
        raise SystemExit(f"internal or unknown field leaked into the v2 request contract: {sorted(request_keys)}")

    sum_events = turn(host, token, thread_id, "Show riskScore grouped by department as a bar chart", identity_context)
    summed = widget(sum_events)
    if summed.get("component", {}).get("kind") != "bar" or exact_groups(summed, "sum") != bound_groups(summed, "sum"):
        raise SystemExit("grouped sum widget did not exactly bind its ConstructDB JSON")

    status, saved = api(host, token, "GET", f"/ui/threads/{thread_id}")
    require(status, 200, saved, "reload persisted U5 transcript")
    durable = [item for message in saved.get("messages", []) for item in message.get("in_chat_widgets", [])]
    if len(durable) != 2 or durable[0].get("widget_id") != pie.get("widget_id"):
        raise SystemExit("reloaded transcript did not retain its result-bound widgets")

    restyled_events = turn(host, token, thread_id, "change this to a bar chart", identity_context)
    restyled = widget(restyled_events)
    if restyled.get("widget_id") != summed.get("widget_id") or restyled.get("result_id") != summed.get("result_id") or restyled.get("component", {}).get("kind") != "bar":
        raise SystemExit("widget re-style did not retain the existing query and result binding")
    if any(event.get("tool") == "ask_constructdb" for event in restyled_events):
        raise SystemExit("successful widget re-style unnecessarily asked a new ConstructDB question")

    line_events = turn(host, token, thread_id, "Devices over time as a line chart", endpoint_context)
    if any(event.get("kind") == "widget" for event in line_events) or "ordered x and numeric y" not in text(line_events):
        raise SystemExit("unbound line widget was not refused with its shape reason")
    missing_events = turn(host, token, thread_id, "Create the missing column widget", endpoint_context)
    if any(event.get("kind") == "widget" for event in missing_events) or "missing column" not in text(missing_events):
        raise SystemExit("missing widget column did not fail closed")
    fabricated_events = turn(host, token, thread_id, "Create a widget using a fabricated result", endpoint_context)
    if any(event.get("kind") == "widget" for event in fabricated_events) or "not produced by a tool" not in text(fabricated_events):
        raise SystemExit("fabricated result id did not fail closed")
    if any(event.get("tool") == "ask_constructdb" for event in fabricated_events):
        raise SystemExit("fabricated result id triggered a replacement data query")
    prose_events = turn(host, token, thread_id, "Explain what widgets are", endpoint_context)
    if any(event.get("kind") == "widget" for event in prose_events):
        raise SystemExit("model prose created a widget without a tool result")

    print("U5 widget acceptance passed with exact grouped count/sum bindings, persistence, re-style reuse, closed v2 requests and fail-closed shape/result checks")


if __name__ == "__main__":
    main()
