#!/usr/bin/env python3
"""Exercise U12 tenant-local sharing, editor/viewer boundaries and chat forks."""

from __future__ import annotations

import os
import time
from typing import Any

from collection_local import ensure_env
from ui_u3_acceptance import api, require, turn
from ui_u10_acceptance import create_thread

USER_B_TOKEN = "u12-user-b-token-0000000000000001"
USER_C_TOKEN = "u12-user-c-token-0000000000000001"


def one_widget(events: list[dict[str, Any]]) -> dict[str, Any]:
    widgets = [event.get("payload", {}) for event in events if event.get("kind") == "widget"]
    if len(widgets) != 1:
        raise SystemExit(f"expected one source widget, got {len(widgets)}")
    return widgets[0]


def message_snapshot(payload: dict[str, Any]) -> list[tuple[str, Any, Any]]:
    return [(message.get("role", ""), message.get("content"), message.get("in_chat_widgets", [])) for message in payload.get("messages", [])]


def main() -> None:
    values = ensure_env()
    owner_token = values["COLLECTION_API_TOKEN"]
    host = f"http://127.0.0.1:{os.environ.get('UI_PORT', '8092')}"

    for token, expected_user in ((owner_token, os.environ.get("UI_USER_ID", "local-operator")), (USER_B_TOKEN, "u12-user-b"), (USER_C_TOKEN, "u12-user-c")):
        status, session = api(host, token, "GET", "/ui/session")
        require(status, 200, session, f"resolve {expected_user} identity")
        if session.get("user_id") != expected_user:
            raise SystemExit(f"token identity mismatch for {expected_user}: {session}")

    for _ in range(30):
        status, models = api(host, owner_token, "GET", "/ui/models")
        if status == 200 and any(model.get("logical_id") == "ui-fixture-agent" for model in models.get("models", [])):
            break
        time.sleep(0.25)
    else:
        raise SystemExit("configured U12 qualification model was not discovered live")

    status, endpoint_schema = api(host, owner_token, "POST", "/v2/collections/endpoints/schema", {})
    require(status, 200, endpoint_schema, "read endpoint schema")
    generation = int(endpoint_schema["generation"])
    context = {
        "version": "ui-context-v1", "route": "/", "search": {"collection": "endpoints", "edges": "all"},
        "selected_collection_id": "endpoints", "edge_filter": "all", "visible_node_ids": ["endpoints", "identities"],
        "in_view": {"schema": {"id": "endpoints", "name": "endpoints", "kind": "collection", "generation": generation}, "visible_collection_ids": ["endpoints", "identities"], "visible_widgets": []},
        "focus": {"kind": "collection", "card": {"id": "endpoints", "name": "endpoints", "kind": "collection", "generation": generation}},
    }

    source_thread = create_thread(host, owner_token, "U12 dashboard source")
    source_widget = one_widget(turn(host, owner_token, source_thread, "Show the endpoint count as a widget.", context))
    status, dashboard = api(host, owner_token, "POST", "/ui/dashboards", {"name": "U12 shared dashboard", "description": "Viewer/editor qualification"})
    require(status, 201, dashboard, "create shared dashboard")
    dashboard_id = str(dashboard["id"])
    status, pinned = api(host, owner_token, "POST", f"/ui/dashboards/{dashboard_id}/widgets", {"thread_id": source_thread, "widget_id": source_widget["widget_id"], "layout_hint": "kpi", "refresh_policy": "retained_snapshot"})
    require(status, 201, pinned, "pin retained exact widget")

    viewer_grant = {"principal_type": "user", "principal_id": "u12-user-b", "role": "viewer"}
    status, _ = api(host, owner_token, "PUT", f"/ui/shares/dashboard/{dashboard_id}", {"grants": [viewer_grant]})
    require(status, 200, _, "share dashboard with viewer")
    status, shared_dashboard = api(host, USER_B_TOKEN, "GET", f"/ui/dashboards/{dashboard_id}")
    require(status, 200, shared_dashboard, "viewer opens live dashboard")
    view = shared_dashboard.get("dashboard", {})
    widgets = shared_dashboard.get("widgets", [])
    if view.get("access_role") != "viewer" or view.get("can_edit") is not False or len(widgets) != 1 or widgets[0].get("render", {}).get("data", {}).get("exact_result", {}).get("count") != 4:
        raise SystemExit("dashboard viewer did not receive one read-only exact widget")
    status, denied = api(host, USER_B_TOKEN, "DELETE", f"/ui/dashboards/{dashboard_id}", {"expected_revision": view["revision"]})
    if status != 403:
        raise SystemExit(f"dashboard viewer mutation did not fail 403: {status} {denied}")
    editor_grant = {"principal_type": "user", "principal_id": "u12-user-b", "role": "editor"}
    status, _ = api(host, owner_token, "PUT", f"/ui/shares/dashboard/{dashboard_id}", {"grants": [editor_grant]})
    require(status, 200, _, "promote dashboard editor")
    status, editor_view = api(host, USER_B_TOKEN, "GET", f"/ui/dashboards/{dashboard_id}")
    require(status, 200, editor_view, "editor opens dashboard")
    if editor_view.get("dashboard", {}).get("access_role") != "editor" or editor_view.get("dashboard", {}).get("can_edit") is not True:
        raise SystemExit("dashboard editor role was not effective")

    original_id = create_thread(host, owner_token, "U12 shared chat")
    turn(host, owner_token, original_id, "Summarize this workspace briefly.", context)
    status, original_at_share = api(host, owner_token, "GET", f"/ui/threads/{original_id}")
    require(status, 200, original_at_share, "snapshot original chat")
    status, _ = api(host, owner_token, "PUT", f"/ui/shares/chat/{original_id}", {"grants": [viewer_grant]})
    require(status, 200, _, "share chat with viewer")
    status, shared_chat = api(host, USER_B_TOKEN, "GET", f"/ui/threads/{original_id}")
    require(status, 200, shared_chat, "viewer opens shared chat")
    if shared_chat.get("thread", {}).get("access_role") != "viewer" or message_snapshot(shared_chat) != message_snapshot(original_at_share):
        raise SystemExit("shared chat was not a read-only transcript snapshot")
    status, denied_turn = api(host, USER_B_TOKEN, "POST", f"/ui/threads/{original_id}/turns", {"content": "mutate original", "context": context, "model": "auto", "effort": "auto"})
    if status != 403:
        raise SystemExit(f"shared chat accepted a turn instead of failing 403: {status} {denied_turn}")
    status, forked = api(host, USER_B_TOKEN, "POST", f"/ui/threads/{original_id}/fork", {"title": "U12 continued chat"})
    require(status, 201, forked, "continue shared chat")
    fork_id = str(forked["id"])
    if forked.get("owner_user_id") != "u12-user-b" or forked.get("origin_thread_id") != original_id or forked.get("access_role") != "owner":
        raise SystemExit("fork ownership or origin was not preserved")
    status, fork_at_creation = api(host, USER_B_TOKEN, "GET", f"/ui/threads/{fork_id}")
    require(status, 200, fork_at_creation, "read fork snapshot")
    if message_snapshot(fork_at_creation) != message_snapshot(shared_chat):
        raise SystemExit("fork did not copy messages and in-chat widgets exactly")
    turn(host, owner_token, original_id, "Add a later owner-only message.", context)
    status, fork_after_original = api(host, USER_B_TOKEN, "GET", f"/ui/threads/{fork_id}")
    require(status, 200, fork_after_original, "reread isolated fork")
    if message_snapshot(fork_after_original) != message_snapshot(fork_at_creation):
        raise SystemExit("later original messages leaked into the fork")

    status, private_skill = api(host, USER_C_TOKEN, "POST", "/ui/skills", {"name": "C private skill", "description": "must remain private", "body": "Never expose this private skill.", "defaults": {"tool_allowlist": []}})
    require(status, 201, private_skill, "create user C private skill")
    status, _ = api(host, USER_B_TOKEN, "GET", f"/ui/skills/{private_skill['id']}")
    if status != 404:
        raise SystemExit(f"user B could read user C private skill: {status}")

    status, _ = api(host, USER_B_TOKEN, "DELETE", f"/ui/dashboards/{dashboard_id}", {"expected_revision": editor_view["dashboard"]["revision"]})
    require(status, 204, _, "dashboard editor mutation")
    status, owner_threads = api(host, owner_token, "GET", "/ui/threads")
    require(status, 200, owner_threads, "single-user local profile remains usable")
    if not any(thread.get("id") == original_id and thread.get("access_role") == "owner" for thread in owner_threads.get("threads", [])):
        raise SystemExit("owner local profile lost its private/owned thread behavior")

    print("U12 acceptance passed: viewer saw exact dashboard count 4 read-only, editor mutated, shared chat forked privately and stayed isolated, private skill stayed private")


if __name__ == "__main__":
    main()
