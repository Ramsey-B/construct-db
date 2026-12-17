#!/usr/bin/env python3
"""Qualify U13 durable overrides, Auto effort reasons and usage rollups."""

from __future__ import annotations

import json
import os
from typing import Any

from collection_local import ensure_env, request


def api(host: str, token: str, method: str, path: str, payload: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    body = None if payload is None else json.dumps(payload, separators=(",", ":")).encode()
    status, raw = request(host, token, method, path, body, "")
    return status, json.loads(raw) if raw else {}


def require(status: int, expected: int, body: dict[str, Any], action: str) -> dict[str, Any]:
    if status != expected:
        raise SystemExit(f"{action} failed with HTTP {status}: {body}")
    return body


def turn(host: str, token: str, thread_id: str, content: str, context: dict[str, Any]) -> dict[str, Any]:
    body = json.dumps({"content": content, "context": context}, separators=(",", ":")).encode()
    status, raw = request(host, token, "POST", f"/ui/threads/{thread_id}/turns", body, "")
    if status != 200:
        raise SystemExit(f"turn failed with HTTP {status}: {raw.decode()}")
    events = [json.loads(line) for line in raw.decode().splitlines() if line.strip()]
    if not events or events[-1].get("kind") != "done":
        raise SystemExit("turn stream was not terminal")
    errors = [event for event in events if event.get("kind") == "error"]
    if errors:
        raise SystemExit(f"turn failed closed: {errors[-1]}")
    usage = [event.get("payload", {}) for event in events if event.get("kind") == "usage"]
    if len(usage) != 1:
        raise SystemExit("turn did not emit one usage event")
    return usage[0]


def main() -> None:
    values = ensure_env()
    token = values["COLLECTION_API_TOKEN"]
    host = f"http://127.0.0.1:{os.environ.get('UI_PORT', '8092')}"
    context = {"version": "ui-context-v1", "route": "/chats", "search": {}, "edge_filter": "all", "visible_node_ids": [], "in_view": {"visible_collection_ids": [], "visible_widgets": []}, "focus": {"kind": "none"}}

    status, models = api(host, token, "GET", "/ui/models")
    require(status, 200, models, "discover model")
    model = next((item["logical_id"] for item in models.get("models", []) if item.get("is_default")), "")
    if not model:
        raise SystemExit("no default qualification model")
    status, before = api(host, token, "GET", "/ui/usage")
    require(status, 200, before, "read initial usage")

    status, thread = api(host, token, "POST", "/ui/threads", {"title": "U13 usage acceptance"})
    require(status, 201, thread, "create U13 thread")
    thread_id = str(thread["id"])
    status, thread = api(host, token, "PUT", f"/ui/threads/{thread_id}/overrides", {"expected_revision": thread["revision"], "model": model, "effort": "high"})
    require(status, 200, thread, "persist explicit overrides")
    explicit = turn(host, token, thread_id, "Explain the current workspace", context)
    if explicit.get("model") != model or explicit.get("effort") != "high" or explicit.get("auto_reason") != "user selected":
        raise SystemExit(f"explicit thread overrides were not used: {explicit}")

    status, saved = api(host, token, "GET", f"/ui/threads/{thread_id}")
    require(status, 200, saved, "reload overridden thread")
    status, thread = api(host, token, "PUT", f"/ui/threads/{thread_id}/overrides", {"expected_revision": saved["thread"]["revision"], "model": "auto", "effort": "auto"})
    require(status, 200, thread, "restore Auto overrides")
    pin = turn(host, token, thread_id, "Pin this", context)
    if pin.get("effort") != "fast" or "Auto:" not in str(pin.get("auto_reason")):
        raise SystemExit(f"Auto pin did not stay cheap: {pin}")
    dashboard = turn(host, token, thread_id, "Build a four-widget dashboard", context)
    if dashboard.get("effort") not in ("default", "high") or "multi-widget" not in str(dashboard.get("auto_reason")):
        raise SystemExit(f"Auto dashboard planning was not elevated and explained: {dashboard}")
    host_only = turn(host, token, thread_id, "Show this thread's usage", context)
    if host_only.get("prompt_tokens") != 0 or host_only.get("completion_tokens") != 0 or host_only.get("model") != "host":
        raise SystemExit(f"host-only turn was not a zero-token event: {host_only}")

    status, saved = api(host, token, "GET", f"/ui/threads/{thread_id}")
    require(status, 200, saved, "read final thread usage")
    status, after = api(host, token, "GET", "/ui/usage")
    require(status, 200, after, "read final usage")
    thread_tokens = saved["usage"]["prompt_tokens"] + saved["usage"]["completion_tokens"]
    before_tokens = before["user"]["totals"]["prompt_tokens"] + before["user"]["totals"]["completion_tokens"]
    after_tokens = after["user"]["totals"]["prompt_tokens"] + after["user"]["totals"]["completion_tokens"]
    if after_tokens - before_tokens != thread_tokens or after["user"]["totals"]["events"] - before["user"]["totals"]["events"] != 4:
        raise SystemExit("usage summary does not match the four persisted thread events")
    print("U13 live acceptance passed with durable overrides, explained Auto effort, zero-token host turns and exact rollups")


if __name__ == "__main__":
    main()
