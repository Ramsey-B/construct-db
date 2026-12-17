#!/usr/bin/env python3
"""Exercise U4 chat meaning writes and explicit confirmation boundaries."""

from __future__ import annotations

import os
import time
from typing import Any

from collection_local import ensure_env
from ui_u2_acceptance import docker_prefix, psql, service_container, ui_database
from ui_u3_acceptance import api, require, text, turn


def confirmation(events: list[dict[str, Any]], action: str) -> dict[str, Any]:
    cards = [event.get("payload", {}) for event in events if event.get("kind") == "confirmation" and event.get("payload", {}).get("action") == action]
    if len(cards) != 1 or not cards[0].get("confirmation_id") or cards[0].get("status") != "pending":
        raise SystemExit(f"expected one pending {action} confirmation")
    return cards[0]


def resolve(host: str, token: str, thread: str, card: dict[str, Any], decision: str) -> dict[str, Any]:
    status, body = api(host, token, "POST", f"/ui/threads/{thread}/confirmations/{card['confirmation_id']}", {"decision": decision})
    return require(status, 200, body, f"{decision} {card['action']}")


def main() -> None:
    values = ensure_env()
    token = values["COLLECTION_API_TOKEN"]
    host = f"http://127.0.0.1:{os.environ.get('UI_PORT', '8092')}"
    docker = docker_prefix()
    postgres = service_container(docker, "postgres")
    ui = service_container(docker, "ui")
    database = ui_database(docker, ui)
    audit_marker = int(psql(docker, postgres, database, "SELECT COALESCE(max(id),0) FROM ui.audit_events;") or "0")

    for _ in range(30):
        status, models = api(host, token, "GET", "/ui/models")
        if status == 200 and any(model.get("logical_id") == "ui-fixture-agent" for model in models.get("models", [])):
            break
        time.sleep(0.25)
    else:
        raise SystemExit("configured U4 qualification model was not discovered live")

    status, schema = api(host, token, "POST", "/v2/collections/endpoints/schema", {})
    require(status, 200, schema, "read endpoint schema")
    generation = int(schema["generation"])
    context = {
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

    status, thread = api(host, token, "POST", "/ui/threads", {"title": "U4 chat write acceptance"})
    require(status, 201, thread, "create U4 thread")
    thread_id = str(thread["id"])

    status, original_tags = api(host, token, "GET", "/v2/collections/endpoints/tags")
    require(status, 200, original_tags, "read original tags")

    note_turn = turn(host, token, thread_id, "Add note u4-chat-note saying Chat-created endpoint meaning.", context)
    if "Saved note u4-chat-note" not in text(note_turn):
        raise SystemExit("chat note write did not report a revision")
    status, note = api(host, token, "GET", "/v2/descriptions/u4-chat-note")
    require(status, 200, note, "read chat-created note")
    if note.get("text") != "Chat-created endpoint meaning." or note.get("scope", {}).get("collections") != ["endpoints"] or note.get("actor") != "local-operator":
        raise SystemExit("chat-created note did not match direct v2 authority")

    tags_turn = turn(host, token, thread_id, "Set tags to security and u4-chat", context)
    if "Saved tags for endpoints" not in text(tags_turn):
        raise SystemExit("chat tag write did not report a revision")
    status, chat_tags = api(host, token, "GET", "/v2/collections/endpoints/tags")
    require(status, 200, chat_tags, "read chat-created tags")
    if chat_tags.get("tags") != ["security", "u4-chat"]:
        raise SystemExit(f"chat tags do not match canonical v2 result: {chat_tags.get('tags')}")

    draft_turn = turn(host, token, thread_id, "Draft relationship u4-chat-owner from endpoints ownerRef to identities principalKey", context)
    if "Approval still requires confirmation" not in text(draft_turn):
        raise SystemExit("relationship draft did not retain the approval boundary")
    status, draft = api(host, token, "GET", "/v2/relationships/u4-chat-owner")
    require(status, 200, draft, "read chat-created relationship draft")
    if draft.get("state") != "draft" or draft.get("actor") != "local-operator":
        raise SystemExit("chat relationship was not an actor-bound draft")

    rejected_approval = confirmation(turn(host, token, thread_id, "Approve relationship u4-chat-owner", context), "relationship.approve")
    status, still_draft = api(host, token, "GET", "/v2/relationships/u4-chat-owner")
    require(status, 200, still_draft, "prove model could not approve")
    if still_draft.get("state") != "draft":
        raise SystemExit("model proposal approved a relationship without a human confirmation")
    resolve(host, token, thread_id, rejected_approval, "reject")
    status, still_draft = api(host, token, "GET", "/v2/relationships/u4-chat-owner")
    require(status, 200, still_draft, "prove rejected confirmation was a no-op")
    if still_draft.get("state") != "draft":
        raise SystemExit("rejected approval changed relationship state")

    approved_card = confirmation(turn(host, token, thread_id, "Approve relationship u4-chat-owner", context), "relationship.approve")
    approved_response = resolve(host, token, thread_id, approved_card, "confirm")
    status, approved = api(host, token, "GET", "/v2/relationships/u4-chat-owner")
    require(status, 200, approved, "read confirmed relationship")
    if approved.get("state") != "approved" or approved_response.get("result", {}).get("revision") != approved.get("revision"):
        raise SystemExit("confirmed relationship does not match direct v2 result")

    delete_card = confirmation(turn(host, token, thread_id, "Delete note u4-chat-note", context), "description.delete")
    resolve(host, token, thread_id, delete_card, "confirm")
    status, deleted_note = api(host, token, "GET", "/v2/descriptions/u4-chat-note")
    require(status, 200, deleted_note, "read deleted note tombstone")
    if not deleted_note.get("deleted"):
        raise SystemExit("confirmed note deletion did not create a tombstone")

    clear_card = confirmation(turn(host, token, thread_id, "Clear every tag", context), "collection.tags.clear")
    resolve(host, token, thread_id, clear_card, "confirm")
    status, cleared = api(host, token, "GET", "/v2/collections/endpoints/tags")
    require(status, 200, cleared, "read cleared tags")
    if cleared.get("tags") != []:
        raise SystemExit("confirmed tag clear retained tags")

    revoke_card = confirmation(turn(host, token, thread_id, "Revoke relationship u4-chat-owner", context), "relationship.revoke")
    resolve(host, token, thread_id, revoke_card, "confirm")
    status, revoked = api(host, token, "GET", "/v2/relationships/u4-chat-owner")
    require(status, 200, revoked, "read revoked relationship")
    if revoked.get("state") != "revoked":
        raise SystemExit("confirmed relationship revoke did not persist")

    status, _ = api(host, token, "PUT", "/v2/collections/endpoints/tags", {"expected_revision": cleared["revision"], "tags": original_tags["tags"]})
    if status != 200:
        raise SystemExit("could not restore original endpoint tags")

    status, saved_thread = api(host, token, "GET", f"/ui/threads/{thread_id}")
    require(status, 200, saved_thread, "read durable U4 transcript")
    statuses = {item.get("status") for item in saved_thread.get("confirmations", [])}
    if not {"accepted", "rejected"}.issubset(statuses):
        raise SystemExit("durable transcript did not retain resolved confirmations")

    audit_rows = psql(docker, postgres, database, f"""
SELECT action,result,count(*)
FROM ui.audit_events
WHERE id>{audit_marker} AND tenant_id='local' AND user_id='local-operator'
  AND diff ? 'http_status'
  AND action IN ('collection.tags.replace','description.write','description.delete','relationship.write','relationship.approve','relationship.revoke')
GROUP BY action,result ORDER BY action,result;
""")
    observed = {tuple(line.split("|", 2)[:2]) for line in audit_rows.splitlines() if line}
    required = {
        ("collection.tags.replace", "ok"), ("description.write", "ok"),
        ("description.delete", "ok"), ("relationship.write", "ok"),
        ("relationship.approve", "ok"), ("relationship.revoke", "ok"),
    }
    if not required.issubset(observed):
        raise SystemExit(f"missing U4 chat audit outcomes: {sorted(required - observed)}")

    print("U4 chat write acceptance passed with v2 parity, CAS confirmations, rejection no-op, actor authority and redacted audit")


if __name__ == "__main__":
    main()
