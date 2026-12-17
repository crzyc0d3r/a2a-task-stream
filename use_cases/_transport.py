"""Shared offline HTTP+JSON transport, SSE framing, and validation helpers."""
from __future__ import annotations

from copy import deepcopy
import hashlib
import json
from typing import Any, Callable
from urllib.parse import urlsplit


def require_non_empty_str(value: Any, name: str) -> str:
    """Validate that *value* is a non-empty, non-whitespace string."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value.strip()


def require_int(
    value: Any,
    name: str,
    *,
    minimum: int | None = None,
    maximum: int | None = None,
) -> int:
    """Validate an integer parameter, explicitly rejecting booleans."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer")
    if minimum is not None and value < minimum:
        raise ValueError(f"{name} must be >= {minimum}")
    if maximum is not None and value > maximum:
        raise ValueError(f"{name} must be <= {maximum}")
    return value


def require_bool(value: Any, name: str) -> bool:
    """Validate a strict boolean parameter."""
    if not isinstance(value, bool):
        raise ValueError(f"{name} must be a boolean")
    return value


def canonical_digest(payload: Any) -> str:
    """Return a deterministic SHA-256 hex digest invariant to hash seed."""
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def make_agent_card(
    name: str,
    interfaces: list[dict[str, str]],
    *,
    streaming: bool | None = True,
    description: str = "A2A HTTP+JSON agent",
    version: str = "1.0.1",
) -> dict[str, Any]:
    """Construct an offline /.well-known/agent-card.json document."""
    capabilities: dict[str, Any] = {}
    if streaming is not None:
        capabilities["streaming"] = streaming
    return {
        "name": name,
        "description": description,
        "version": version,
        "defaultInputModes": ["text/plain"],
        "defaultOutputModes": ["text/plain", "application/json"],
        "skills": [
            {
                "id": "primary",
                "name": name,
                "description": description,
                "tags": ["a2a", "task-stream"],
            }
        ],
        "supportedInterfaces": deepcopy(interfaces),
        "capabilities": capabilities,
    }


def make_task_snapshot(
    task_id: str,
    context_id: str,
    state: str,
    artifacts: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build an A2A Task snapshot object."""
    return {
        "id": task_id,
        "contextId": context_id,
        "status": {"state": state},
        "artifacts": deepcopy(artifacts) if artifacts else [],
    }


def make_artifact_update(
    task_id: str,
    context_id: str,
    artifact_id: str,
    parts: list[dict[str, Any]],
    *,
    append: bool = False,
    last_chunk: bool = False,
) -> dict[str, Any]:
    """Build an A2A StreamResponse artifactUpdate event."""
    return {
        "artifactUpdate": {
            "taskId": task_id,
            "contextId": context_id,
            "artifact": {
                "artifactId": artifact_id,
                "parts": deepcopy(parts),
            },
            "append": append,
            "lastChunk": last_chunk,
        }
    }


def make_status_update(task_id: str, context_id: str, state: str) -> dict[str, Any]:
    """Build an A2A StreamResponse statusUpdate event."""
    return {
        "statusUpdate": {
            "taskId": task_id,
            "contextId": context_id,
            "status": {"state": state},
        }
    }


def encode_sse(
    events: list[dict[str, Any]],
    *,
    truncated_event: dict[str, Any] | None = None,
    truncate_chars: int = 24,
    heartbeat_comment: str | None = None,
    multiline_first: bool = False,
) -> str:
    """Serialize A2A events to SSE wire text with optional mid-frame truncation."""
    chunks: list[str] = []
    if heartbeat_comment:
        chunks.append(f": {heartbeat_comment}\n")
    for idx, event in enumerate(events):
        if multiline_first and idx == 0:
            pretty_lines = json.dumps(event, indent=2, sort_keys=True).splitlines()
            chunks.append("".join(f"data: {line}\n" for line in pretty_lines) + "\n")
        else:
            raw = json.dumps(event, separators=(",", ":"), sort_keys=True)
            chunks.append(f"data: {raw}\n\n")
    if truncated_event is not None:
        raw = json.dumps(truncated_event, separators=(",", ":"), sort_keys=True)
        cut = max(8, min(truncate_chars, len(raw) - 4))
        chunks.append(f"data: {raw[:cut]}")
    return "".join(chunks)


class RoutedTransport:
    """Deterministic HTTP-shaped transport checking A2A 1.0 headers and routing."""

    def __init__(
        self,
        origin: str,
        agent_card: dict[str, Any],
        handler: Callable[[str, str, dict[str, str], Any], Any],
        *,
        expected_base: str | None = None,
        strict_headers: bool = True,
    ) -> None:
        parts = urlsplit(origin)
        if not parts.scheme or not parts.netloc:
            raise ValueError(f"Invalid origin URL: {origin!r}")
        self.origin = f"{parts.scheme}://{parts.netloc}"
        self.card_url = f"{self.origin}/.well-known/agent-card.json"
        self.agent_card = deepcopy(agent_card)
        self.expected_base = expected_base.rstrip("/") if expected_base else None
        self.strict_headers = strict_headers
        self._handler = handler
        self.calls: list[dict[str, Any]] = []

    def __call__(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: Any,
    ) -> Any:
        recorded_headers = deepcopy(headers) if headers is not None else {}
        recorded_body = deepcopy(body)
        self.calls.append(
            {
                "method": method,
                "url": url,
                "headers": recorded_headers,
                "body": recorded_body,
            }
        )
        if method == "GET" and url == self.card_url:
            return deepcopy(self.agent_card)

        if self.strict_headers:
            if recorded_headers.get("A2A-Version") != "1.0":
                raise AssertionError(f"Missing or invalid A2A-Version header on {method} {url}")
            if url.endswith((":stream", ":subscribe")):
                if recorded_headers.get("Accept") != "text/event-stream":
                    raise AssertionError(f"Missing Accept: text/event-stream header on {method} {url}")

        if self.expected_base is not None:
            if not url.startswith(self.expected_base):
                raise AssertionError(
                    f"Request URL {url!r} does not match selected base {self.expected_base!r}"
                )
            path = url[len(self.expected_base) :]
        else:
            parsed = urlsplit(url)
            path = parsed.path

        return deepcopy(self._handler(method, path, recorded_headers, recorded_body))
