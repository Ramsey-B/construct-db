#!/usr/bin/env python3
"""Exercise U10 per-user memory, bounded cross-thread use, and forget semantics."""

from __future__ import annotations

import os
import time
from typing import Any

from collection_local import ensure_env
from ui_u1_acceptance import seed_collection
from ui_u3_acceptance import api, require, turn


def tool_result(events: list[dict[str, Any]], name: str) -> dict[str, Any]:
    matches = [event.get("payload", {}) for event in events if event.get("kind") == "tool_finished" and event.get("tool") == name]
    if len(matches) != 1:
        raise SystemExit(f"expected one {name} result, got {len(matches)}")
    return matches[0]


def exact_count(events: list[dict[str, Any]]) -> int:
    result = tool_result(events, "ask_constructdb")
    return int(result.get("result", {}).get("count", -1))


def confirmation(events: list[dict[str, Any]], action: str) -> dict[str, Any]:
    cards = [event.get("payload", {}) for event in events if event.get("kind") == "confirmation" and event.get("payload", {}).get("action") == action]
    if len(cards) != 1 or cards[0].get("status") != "pending":
        raise SystemExit(f"expected one pending {action} confirmation")
    return cards[0]


def create_thread(host: str, token: str, title: str) -> str:
    status, thread = api(host, token, "POST", "/ui/threads", {"title": title})
    require(status, 201, thread, f"create {title}")
    return str(thread["id"])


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
        raise SystemExit("configured U10 qualification model was not discovered live")

    intune_generation = seed_collection(host, token, "intune", {
        "managed-1": '{"deviceId":"managed-1","platform":"windows"}',
        "managed-2": '{"deviceId":"managed-2","platform":"macos"}',
    })
    status, endpoint_schema = api(host, token, "POST", "/v2/collections/endpoints/schema", {})
    require(status, 200, endpoint_schema, "read endpoint schema")
    endpoint_generation = int(endpoint_schema["generation"])
    context = {
        "version": "ui-context-v1",
        "route": "/",
        "search": {"collection": "endpoints", "edges": "all"},
        "selected_collection_id": "endpoints",
        "edge_filter": "all",
        "visible_node_ids": ["endpoints", "identities", "intune"],
        "in_view": {
            "schema": {"id": "endpoints", "name": "endpoints", "kind": "collection", "generation": endpoint_generation},
            "visible_collection_ids": ["endpoints", "identities", "intune"],
            "visible_widgets": [],
        },
        "focus": {"kind": "collection", "card": {"id": "endpoints", "name": "endpoints", "kind": "collection", "generation": endpoint_generation}},
    }

    status, existing = api(host, token, "GET", "/ui/memories")
    require(status, 200, existing, "list existing memories")
    for memory in existing.get("memories", []):
        status, _ = api(host, token, "DELETE", f"/ui/memories/{memory['id']}")
        if status != 204:
            raise SystemExit("could not reset synthetic U10 memories")

    status, descriptions_before = api(host, token, "POST", "/v2/descriptions/search", {"collection": "intune", "limit": 100})
    require(status, 200, descriptions_before, "snapshot Intune descriptions")
    status, relationships_before = api(host, token, "POST", "/v2/relationships/search", {"collection": "intune", "limit": 100})
    require(status, 200, relationships_before, "snapshot Intune relationships")

    remember_thread = create_thread(host, token, "U10 remember acceptance")
    remembered = tool_result(turn(host, token, remember_thread, "Remember that Intune is the device collection.", context), "remember_memory")
    memory = remembered.get("memory", {})
    if remembered.get("status") != "remembered" or memory.get("body") != "Intune is the device collection." or memory.get("source") != "explicit":
        raise SystemExit("explicit chat memory was not saved exactly")
    intune_memory_id = str(memory.get("id", ""))

    scoped_thread = create_thread(host, token, "U10 cross-thread scope acceptance")
    scoped = turn(host, token, scoped_thread, "How many devices are there?", context)
    if exact_count(scoped) != 2:
        raise SystemExit("new thread did not use the Intune device vocabulary memory")

    this_thread = create_thread(host, token, "U10 remember-this acceptance")
    turn(host, token, this_thread, "Use concise explanations for operators.", context)
    remembered_this = tool_result(turn(host, token, this_thread, "Remember this.", context), "remember_memory")
    if remembered_this.get("memory", {}).get("body") != "Use concise explanations for operators.":
        raise SystemExit("remember-this did not bind the prior user turn")

    status, before_proposal = api(host, token, "GET", "/ui/memories")
    require(status, 200, before_proposal, "list memories before proposal")
    proposal = confirmation(turn(host, token, this_thread, "Suggest a memory for single-count widgets.", context), "memory.accept")
    status, still_before = api(host, token, "GET", "/ui/memories")
    require(status, 200, still_before, "prove proposal is not yet memory")
    if len(still_before.get("memories", [])) != len(before_proposal.get("memories", [])):
        raise SystemExit("agent-proposed memory crossed the confirmation boundary")
    status, accepted = api(host, token, "POST", f"/ui/threads/{this_thread}/confirmations/{proposal['confirmation_id']}", {"decision": "confirm"})
    require(status, 200, accepted, "accept proposed memory")
    if accepted.get("result", {}).get("source") != "proposed" or accepted.get("confirmation", {}).get("status") != "accepted":
        raise SystemExit("accepted memory proposal did not persist atomically")

    forgotten = tool_result(turn(host, token, scoped_thread, "Forget the Intune device collection memory.", context), "forget_memory")
    if forgotten.get("status") != "forgotten" or forgotten.get("memory_id") != intune_memory_id:
        raise SystemExit("chat forget did not remove the injected memory id")
    status, after_forget = api(host, token, "GET", "/ui/memories")
    require(status, 200, after_forget, "list memories after forget")
    if any(item.get("id") == intune_memory_id for item in after_forget.get("memories", [])):
        raise SystemExit("forgotten Intune memory remained visible")

    unscoped_thread = create_thread(host, token, "U10 forgotten scope acceptance")
    unscoped = turn(host, token, unscoped_thread, "How many devices are there?", context)
    if exact_count(unscoped) != 4:
        raise SystemExit("forgotten memory still influenced a new thread")

    status, descriptions_after = api(host, token, "POST", "/v2/descriptions/search", {"collection": "intune", "limit": 100})
    require(status, 200, descriptions_after, "recheck Intune descriptions")
    status, relationships_after = api(host, token, "POST", "/v2/relationships/search", {"collection": "intune", "limit": 100})
    require(status, 200, relationships_after, "recheck Intune relationships")
    if descriptions_after.get("descriptions") != descriptions_before.get("descriptions") or relationships_after.get("relations") != relationships_before.get("relations"):
        raise SystemExit("memory changed ConstructDB description or relationship authority")

    print(f"U10 acceptance passed: memory scoped 2 Intune records at generation {intune_generation}, remember-this and proposal confirmation worked, forget restored endpoint count 4")


if __name__ == "__main__":
    main()
