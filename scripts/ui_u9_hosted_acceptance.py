#!/usr/bin/env python3
"""Exercise the U9 release journey with the configured hosted chat model.

This is deliberately separate from the deterministic Playwright fixture. The
model must choose the typed actions; the host remains authoritative for exact
questions, widgets, writes, dashboard persistence, and confirmations.
"""

from __future__ import annotations

import os
import time
from typing import Any

from collection_local import ensure_env
from ui_u3_acceptance import api, require, text, turn


def tool_result(events: list[dict[str, Any]], name: str) -> dict[str, Any]:
    matches = [event.get("payload", {}) for event in events if event.get("kind") == "tool_finished" and event.get("tool") == name]
    if len(matches) != 1:
        errors = [event.get("error", {}) for event in events if event.get("kind") == "error"]
        raise SystemExit(f"expected one {name} result, got {len(matches)}; stream errors={errors}")
    return matches[0]


def one_widget(events: list[dict[str, Any]]) -> dict[str, Any]:
    matches = [event.get("payload", {}) for event in events if event.get("kind") == "widget"]
    if len(matches) != 1:
        raise SystemExit(f"expected one hosted-model widget, got {len(matches)}: {text(events)}")
    return matches[0]


def pending_confirmation(events: list[dict[str, Any]], action: str) -> dict[str, Any]:
    matches = [event.get("payload", {}) for event in events if event.get("kind") == "confirmation" and event.get("payload", {}).get("action") == action]
    if len(matches) != 1 or matches[0].get("status") != "pending":
        raise SystemExit(f"expected one pending {action} confirmation")
    return matches[0]


def main() -> None:
    values = ensure_env()
    token = values["COLLECTION_API_TOKEN"]
    host = f"http://127.0.0.1:{os.environ.get('UI_PORT', '8092')}"

    discovered: dict[str, Any] = {}
    for _ in range(40):
        status, discovered = api(host, token, "GET", "/ui/models")
        if status == 200 and discovered.get("models"):
            break
        time.sleep(0.25)
    else:
        raise SystemExit("no hosted model was discovered for U9")
    model = str(discovered["models"][0].get("logical_id", ""))
    if not model or model == "ui-fixture-agent":
        raise SystemExit("U9 hosted accuracy cannot run against the deterministic fixture model")

    status, schema = api(host, token, "POST", "/v2/collections/endpoints/schema", {})
    require(status, 200, schema, "read endpoints release schema")
    generation = int(schema["generation"])
    context: dict[str, Any] = {
        "version": "ui-context-v1",
        "route": "/",
        "search": {"collection": "endpoints", "edges": "all"},
        "selected_collection_id": "endpoints",
        "edge_filter": "all",
        "visible_node_ids": ["endpoints", "identities", "software"],
        "in_view": {
            "schema": {"id": "endpoints", "name": "endpoints", "kind": "collection", "generation": generation},
            "visible_collection_ids": ["endpoints", "identities", "software"],
            "visible_widgets": [],
        },
        "focus": {"kind": "collection", "card": {"id": "endpoints", "name": "endpoints", "kind": "collection", "generation": generation}},
    }

    status, created = api(host, token, "POST", "/ui/threads", {"title": "U9 hosted release qualification"})
    require(status, 201, created, "create U9 hosted thread")
    thread_id = str(created["id"])

    looking = turn(host, token, thread_id, "What am I looking at?", context, model)
    looking_text = text(looking).lower()
    if "endpoints" not in looking_text or str(generation) not in looking_text:
        raise SystemExit("hosted model did not use the selected release context")

    rendered = turn(host, token, thread_id, "How many endpoints are there? Render the exact answer as a stat widget.", context, model)
    widget = one_widget(rendered)
    if widget.get("component", {}).get("kind") != "stat":
        raise SystemExit("hosted model did not request a stat widget")
    rows = widget.get("data", {}).get("rows", [])
    exact = widget.get("data", {}).get("exact_result", {})
    if len(rows) != 1 or rows[0].get("value") != 4 or exact.get("count") != 4:
        raise SystemExit(f"hosted widget did not bind the frozen exact count: rows={rows}, exact={exact}")
    widget_id = str(widget.get("widget_id", ""))
    if not widget_id:
        raise SystemExit("hosted widget did not receive a host-issued id")

    created_dashboard = turn(host, token, thread_id, "Create a dashboard named U9 Hosted Qualification.", context, model)
    dashboard_payload = tool_result(created_dashboard, "create_dashboard")
    dashboard = dashboard_payload.get("dashboard", {})
    dashboard_id = str(dashboard.get("id", ""))
    if dashboard_payload.get("status") != "created" or not dashboard_id:
        raise SystemExit("hosted model did not create the qualification dashboard")

    pin_context = {
        **context,
        "route": f"/dashboards/{dashboard_id}",
        "in_view": {
            **context["in_view"],
            "dashboard": {"id": dashboard_id, "name": "U9 Hosted Qualification", "kind": "dashboard"},
        },
        "last_in_chat_widget": {"id": widget_id, "name": str(widget.get("title", "Endpoint count")), "kind": "in_chat_widget"},
        "mentions": [{"id": dashboard_id, "name": "U9 Hosted Qualification", "kind": "dashboard"}],
    }
    pinned = turn(host, token, thread_id, "Pin the most recent stat widget to the U9 Hosted Qualification dashboard as a KPI using current data.", pin_context, model)
    if tool_result(pinned, "pin_widget").get("status") != "pinned":
        raise SystemExit("hosted model did not pin the result-bound widget")
    status, persisted_dashboard = api(host, token, "GET", f"/ui/dashboards/{dashboard_id}")
    require(status, 200, persisted_dashboard, "reload hosted qualification dashboard")
    if len(persisted_dashboard.get("widgets", [])) != 1:
        raise SystemExit("hosted pin did not persist exactly one dashboard widget")

    note = turn(host, token, thread_id, "Add this exact description to the selected endpoints collection: U9 hosted release fixture for the selected endpoints collection.", context, model)
    note_result = tool_result(note, "upsert_description")
    note_id = str(note_result.get("id", ""))
    if not note_id:
        raise SystemExit("hosted description write did not return an authoritative artifact id")
    status, description = api(host, token, "GET", f"/v2/descriptions/{note_id}")
    require(status, 200, description, "read hosted qualification description")
    if description.get("text") != "U9 hosted release fixture for the selected endpoints collection." or description.get("scope", {}).get("collections") != ["endpoints"]:
        raise SystemExit("hosted description did not match the frozen requested meaning")

    requested_relationship_id = "u9-hosted-owner"
    drafted = turn(
        host,
        token,
        thread_id,
        f"Draft relationship with ID {requested_relationship_id} from collection endpoints field ownerRef to collection identities field principalKey using string equality, with description endpoint owner identity.",
        context,
        model,
    )
    draft_result = tool_result(drafted, "upsert_relationship")
    relationship_id = str(draft_result.get("id", ""))
    if relationship_id != requested_relationship_id:
        raise SystemExit(f"hosted relationship write did not retain the requested authoritative id: {relationship_id}")
    status, relationship = api(host, token, "GET", f"/v2/relationships/{relationship_id}")
    require(status, 200, relationship, "read hosted relationship draft")
    definition = relationship.get("definition", {})
    pairs = definition.get("pairs", [])
    if relationship.get("state") != "draft" or definition.get("left", {}).get("collection") != "endpoints" or definition.get("right", {}).get("collection") != "identities" or len(pairs) != 1:
        raise SystemExit("hosted relationship proposal did not match the frozen draft oracle")
    if "requires confirmation" not in text(drafted).lower():
        raise SystemExit("hosted relationship draft did not report its confirmation boundary")

    approval = turn(host, token, thread_id, f"Approve relationship {relationship_id}.", context, model)
    card = pending_confirmation(approval, "relationship.approve")
    status, still_draft = api(host, token, "GET", f"/v2/relationships/{relationship_id}")
    require(status, 200, still_draft, "prove hosted approval requires confirmation")
    if still_draft.get("state") != "draft" or not card.get("confirmation_id"):
        raise SystemExit("hosted proposal crossed the human confirmation boundary")

    status, saved = api(host, token, "GET", f"/ui/threads/{thread_id}")
    require(status, 200, saved, "reload hosted U9 transcript")
    if saved.get("usage", {}).get("prompt_tokens", 0) <= 0 or saved.get("usage", {}).get("completion_tokens", 0) <= 0:
        raise SystemExit("hosted U9 path did not record provider usage")

    print(f"U9 hosted acceptance passed with {model}: context, exact stat, pin, description, draft and pending confirmation")


if __name__ == "__main__":
    main()
