#!/usr/bin/env python3
"""Exercise U11 skill creation, attachment, prompt effect and detachment."""

from __future__ import annotations

import os
import time
from typing import Any

from collection_local import ensure_env
from ui_u3_acceptance import api, require, turn
from ui_u10_acceptance import confirmation, create_thread, tool_result


def widget(events: list[dict[str, Any]]) -> dict[str, Any]:
    matches = [event.get("payload", {}) for event in events if event.get("kind") == "widget"]
    if len(matches) != 1:
        raise SystemExit(f"expected one widget, got {len(matches)}")
    return matches[0]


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
        raise SystemExit("configured U11 qualification model was not discovered live")

    status, endpoint_schema = api(host, token, "POST", "/v2/collections/endpoints/schema", {})
    require(status, 200, endpoint_schema, "read endpoint schema")
    endpoint_generation = int(endpoint_schema["generation"])
    context = {
        "version": "ui-context-v1",
        "route": "/",
        "search": {"collection": "endpoints", "edges": "all"},
        "selected_collection_id": "endpoints",
        "edge_filter": "all",
        "visible_node_ids": ["endpoints", "identities"],
        "in_view": {
            "schema": {"id": "endpoints", "name": "endpoints", "kind": "collection", "generation": endpoint_generation},
            "visible_collection_ids": ["endpoints", "identities"],
            "visible_widgets": [],
        },
        "focus": {"kind": "collection", "card": {"id": "endpoints", "name": "endpoints", "kind": "collection", "generation": endpoint_generation}},
    }

    status, existing = api(host, token, "GET", "/ui/skills")
    require(status, 200, existing, "list existing skills")
    for item in existing.get("skills", []):
        if item.get("name") == "Single-count discipline":
            status, _ = api(host, token, "DELETE", f"/ui/skills/{item['id']}", {"expected_revision": item["revision"]})
            if status != 204:
                raise SystemExit("could not reset the synthetic U11 skill")

    thread_id = create_thread(host, token, "U11 skills acceptance")
    created = tool_result(turn(host, token, thread_id, "Create a skill named Single-count discipline for gauge counts and explicit relationship confirmation.", context), "create_skill")
    skill = created.get("skill", {})
    skill_id = str(skill.get("id", ""))
    expected_body = "Prefer gauges for single counts; always confirm relationship writes."
    if created.get("status") != "created" or skill.get("body") != expected_body or skill.get("defaults", {}).get("default_widget_kind") != "gauge":
        raise SystemExit("chat did not create the closed markdown skill exactly")

    update = {
        "expected_revision": skill["revision"],
        "name": skill["name"],
        "description": "Updated U11 acceptance preference.",
        "body": expected_body,
        "defaults": skill["defaults"],
    }
    status, updated = api(host, token, "PUT", f"/ui/skills/{skill_id}", update)
    require(status, 200, updated, "revision-check skill edit")
    if updated.get("revision") != skill.get("revision", 0) + 1:
        raise SystemExit("skill edit did not advance revision")
    status, _ = api(host, token, "PUT", f"/ui/skills/{skill_id}", update)
    if status != 409:
        raise SystemExit(f"stale skill edit did not fail with 409: {status}")

    attached = tool_result(turn(host, token, thread_id, "Attach Single-count discipline to this skill chat.", context), "attach_skill")
    if attached.get("status") != "attached" or attached.get("skill_id") != skill_id:
        raise SystemExit("chat did not attach the owned library skill")

    gauge = widget(turn(host, token, thread_id, "Show the endpoint count as a widget.", context))
    if gauge.get("component", {}).get("kind") != "gauge" or gauge.get("data", {}).get("exact_result", {}).get("count") != 4:
        raise SystemExit("attached skill did not produce a gauge bound to exact endpoint count 4")

    drafted = tool_result(turn(host, token, thread_id, "Draft relationship u11-skill-owner.", context), "upsert_relationship")
    if drafted.get("state") != "draft":
        raise SystemExit("skill relationship qualification did not stop at a draft")
    card = confirmation(turn(host, token, thread_id, "Approve relationship u11-skill-owner.", context), "relationship.approve")
    if card.get("status") != "pending":
        raise SystemExit("relationship approval crossed the explicit confirmation boundary")
    status, relationship = api(host, token, "GET", "/v2/relationships/u11-skill-owner")
    require(status, 200, relationship, "reread skill relationship")
    if relationship.get("state") != "draft":
        raise SystemExit("pending skill-guided approval changed relationship authority")

    detached = tool_result(turn(host, token, thread_id, "Detach Single-count discipline from this skill chat.", context), "detach_skill")
    if detached.get("status") != "detached" or detached.get("skill_id") != skill_id:
        raise SystemExit("chat did not detach the attached skill")
    default_widget = widget(turn(host, token, thread_id, "Show the endpoint count as a widget.", context))
    if default_widget.get("component", {}).get("kind") != "stat" or default_widget.get("data", {}).get("exact_result", {}).get("count") != 4:
        raise SystemExit("detaching the skill did not restore the exact default stat behavior")

    status, thread = api(host, token, "GET", f"/ui/threads/{thread_id}")
    require(status, 200, thread, "reread detached thread")
    if thread.get("skills"):
        raise SystemExit("detached skill remained in the durable thread response")
    print("U11 acceptance passed: chat-created skill rendered exact gauge count 4, approval stayed pending, detach restored exact stat count 4")


if __name__ == "__main__":
    main()
