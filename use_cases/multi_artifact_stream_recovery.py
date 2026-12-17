"""Use Case 1: Multi-artifact incident report stream recovery over flaky SSE links.

Demonstrates how ``taskstream.Client`` and ``taskstream.events.Tracker`` reassemble
multiple sequentially produced artifacts across mid-frame SSE drops, draft
replacements (``append=False``), incremental appends (``append=True``), and
independent artifact closure (``lastChunk=True``) without duplicating chunks, and
contrasts this against a naive reconnect client that appends subscription snapshots
onto local partial state. Per A2A Task snapshot semantics, recovery snapshots reset
``Tracker.closed`` so ``closed_artifacts`` reflects artifacts closed after the final
reconnect snapshot.
"""
from __future__ import annotations

from copy import deepcopy
import random
from typing import Any
from urllib.parse import quote

from taskstream.client import Client
from taskstream.discovery import discover
from taskstream.events import TERMINAL, Tracker, frames

from ._transport import (
    RoutedTransport,
    canonical_digest,
    encode_sse,
    make_agent_card,
    make_artifact_update,
    make_status_update,
    make_task_snapshot,
    require_bool,
    require_int,
    require_non_empty_str,
)

SLUG = "multi_artifact_stream_recovery"
TITLE = "Multi-Artifact Incident Report Stream Recovery"
SUMMARY = (
    "Reassemble multi-artifact incident reports across mid-frame SSE drops, "
    "draft revisions, and early artifact closures without duplicating delivered chunks."
)

DEFAULT_ORIGIN = "https://sre-agent.example"
DEFAULT_BASE = DEFAULT_ORIGIN + "/a2a/v1"


def build_incident_stream_plan(
    *,
    incident_id: str = "inc-4821",
    chunks_per_artifact: int = 8,
    seed: int = 42,
) -> dict[str, Any]:
    """Build a deterministic multi-artifact incident event sequence and ground truth."""
    incident_id = require_non_empty_str(incident_id, "incident_id")
    chunks_per_artifact = require_int(chunks_per_artifact, "chunks_per_artifact", minimum=2, maximum=500)
    seed = require_int(seed, "seed")

    rng = random.Random(seed)
    services = ("checkout-api", "ledger-worker", "edge-proxy", "session-store", "billing-db")
    regions = ("us-east-1", "us-west-2", "eu-central-1")
    primary_svc = rng.choice(services)
    region = rng.choice(regions)
    task_id = f"postmortem-{incident_id}"
    context_id = f"sre-{region}"

    events: list[dict[str, Any]] = []
    # Artifact 1: timeline (streamed incrementally and closed early via lastChunk=True)
    timeline_parts: list[dict[str, Any]] = []
    for idx in range(chunks_per_artifact):
        total_min = 14 * 60 + 10 + idx * 2
        hour = (total_min // 60) % 24
        minute = total_min % 60
        latency_ms = 140 + rng.randint(25, 420)
        part = {
            "text": (
                f"[{hour:02d}:{minute:02d}Z] {primary_svc} ({region}) "
                f"p99={latency_ms}ms shard={idx % 4}\n"
            )
        }
        timeline_parts.append(part)
        events.append(
            make_artifact_update(
                task_id,
                context_id,
                "timeline",
                [part],
                append=idx > 0,
                last_chunk=idx == chunks_per_artifact - 1,
            )
        )

    # Artifact 2: root_cause (preliminary draft replaced via append=False, then appended)
    draft_part = {
        "text": (
            f"DRAFT hypothesis: transient packet loss on {primary_svc} "
            f"in {region} (pending trace confirmation).\n"
        )
    }
    events.append(
        make_artifact_update(
            task_id,
            context_id,
            "root_cause",
            [draft_part],
            append=False,
            last_chunk=False,
        )
    )

    root_cause_parts: list[dict[str, Any]] = []
    revised_lead = {
        "text": (
            f"CONFIRMED root cause ({incident_id}): connection pool exhaustion "
            f"in {primary_svc} ({region}) triggered by retry amplification.\n"
        )
    }
    root_cause_parts.append(revised_lead)
    events.append(
        make_artifact_update(
            task_id,
            context_id,
            "root_cause",
            [revised_lead],
            append=False,
            last_chunk=False,
        )
    )
    for idx in range(1, chunks_per_artifact):
        saturation = 82 + rng.randint(1, 17)
        part = {
            "text": (
                f"Evidence #{idx}: pool_wait_queue={saturation}% "
                f"error_budget_burn={rng.randint(2, 15)}bp\n"
            )
        }
        root_cause_parts.append(part)
        events.append(
            make_artifact_update(
                task_id,
                context_id,
                "root_cause",
                [part],
                append=True,
                last_chunk=idx == chunks_per_artifact - 1,
            )
        )

    # Artifact 3: remediation (mixed text and structured action items)
    owners = ("platform-sre", "db-reliability", "edge-routing", "payments-core")
    remediation_parts: list[dict[str, Any]] = []
    for idx in range(chunks_per_artifact):
        owner = owners[(idx + seed) % len(owners)]
        priority = "P0" if idx == 0 else ("P1" if idx < 3 else "P2")
        part = {
            "text": f"Action {idx + 1} [{priority}] ({owner}): cap retries and enforce circuit breaker #{idx + 1}.\n",
            "data": {
                "step": idx + 1,
                "priority": priority,
                "owner": owner,
                "target": primary_svc,
            },
        }
        remediation_parts.append(part)
        events.append(
            make_artifact_update(
                task_id,
                context_id,
                "remediation",
                [part],
                append=idx > 0,
                last_chunk=idx == chunks_per_artifact - 1,
            )
        )

    events.append(make_status_update(task_id, context_id, "TASK_STATE_COMPLETED"))

    ground_truth = {
        "timeline": deepcopy(timeline_parts),
        "root_cause": deepcopy(root_cause_parts),
        "remediation": deepcopy(remediation_parts),
    }

    return {
        "incident_id": incident_id,
        "task_id": task_id,
        "context_id": context_id,
        "primary_service": primary_svc,
        "region": region,
        "events": events,
        "ground_truth": ground_truth,
    }


def _default_drop_indices(event_count: int) -> tuple[int, ...]:
    """Select deterministic mid-stream drop offsets spanning all three artifacts."""
    if event_count < 6:
        return (max(1, event_count // 2),)
    first = max(2, event_count // 5)
    second = max(first + 2, event_count // 2)
    third = max(second + 2, (event_count * 4) // 5)
    candidates = sorted({i for i in (first, second, third) if 1 <= i < event_count - 1})
    return tuple(candidates)


def _validate_drop_indices(
    drop_indices: Any,
    event_count: int,
    *,
    allow_none: bool = True,
) -> tuple[int, ...]:
    if drop_indices is None:
        if allow_none:
            return _default_drop_indices(event_count)
        raise ValueError("drop_indices must be a sequence of integer event positions")
    if isinstance(drop_indices, (str, bytes, dict)):
        raise ValueError("drop_indices must be a sequence of integer event positions")
    try:
        raw_list = list(drop_indices)
    except TypeError as exc:
        raise ValueError("drop_indices must be an iterable of integer event positions") from exc
    seen: set[int] = set()
    validated: list[int] = []
    for item in raw_list:
        idx = require_int(item, "drop_index", minimum=1, maximum=event_count - 2)
        if idx in seen:
            raise ValueError(f"Duplicate drop index: {idx}")
        seen.add(idx)
        validated.append(idx)
    return tuple(sorted(validated))


def _validate_plan(plan: Any) -> dict[str, Any]:
    if not isinstance(plan, dict):
        raise ValueError("plan must be a dictionary produced by build_incident_stream_plan()")
    require_non_empty_str(plan.get("incident_id"), "plan.incident_id")
    require_non_empty_str(plan.get("task_id"), "plan.task_id")
    require_non_empty_str(plan.get("context_id"), "plan.context_id")
    events = plan.get("events")
    if not isinstance(events, list) or len(events) < 2:
        raise ValueError("plan.events must be a list with at least 2 events")
    ground_truth = plan.get("ground_truth")
    if not isinstance(ground_truth, dict) or not ground_truth:
        raise ValueError("plan.ground_truth must be a non-empty dictionary")
    return plan


class _FlakyIncidentServer:
    """Stateful offline A2A server emitting chunked SSE streams with mid-frame drops."""

    def __init__(
        self,
        plan: dict[str, Any],
        drop_indices: tuple[int, ...],
        *,
        drop_first_subscribe_immediately: bool = False,
    ) -> None:
        self.plan = plan
        self.events: list[dict[str, Any]] = plan["events"]
        self.drop_set = set(drop_indices)
        self.drop_first_subscribe_immediately = drop_first_subscribe_immediately
        self._dropped_subscribe_once = False
        self.cursor = 0
        self.server_tracker = Tracker()
        self.server_tracker.snapshot(
            make_task_snapshot(plan["task_id"], plan["context_id"], "TASK_STATE_WORKING", [])
        )
        self.drops_emitted = 0
        self.truncated_frames_emitted = 0
        self.early_closures_observed = 0
        self.revisions_observed = 0

    def _current_snapshot(self) -> dict[str, Any]:
        artifacts = [
            {"artifactId": aid, "parts": deepcopy(parts)}
            for aid, parts in self.server_tracker.artifacts.items()
        ]
        return make_task_snapshot(
            self.plan["task_id"],
            self.plan["context_id"],
            self.server_tracker.state,
            artifacts,
        )

    def _emit_stream_segment(self, *, is_subscribe: bool) -> str:
        if is_subscribe and self.drop_first_subscribe_immediately and not self._dropped_subscribe_once:
            self._dropped_subscribe_once = True
            self.drops_emitted += 1
            self.truncated_frames_emitted += 1
            # Connection breaks before the first complete subscription snapshot finishes.
            return encode_sse([], truncated_event={"task": self._current_snapshot()}, truncate_chars=18)

        batch: list[dict[str, Any]] = [{"task": self._current_snapshot()}]
        truncated_next: dict[str, Any] | None = None

        while self.cursor < len(self.events):
            ev = self.events[self.cursor]
            if "artifactUpdate" in ev:
                au = ev["artifactUpdate"]
                aid = au["artifact"]["artifactId"]
                if not au.get("append", False) and aid in self.server_tracker.artifacts:
                    self.revisions_observed += 1
            self.server_tracker.apply(ev, first=False)
            if "artifactUpdate" in ev and ev["artifactUpdate"].get("lastChunk"):
                if not self.server_tracker.done:
                    self.early_closures_observed += 1
            batch.append(ev)
            self.cursor += 1
            if self.cursor in self.drop_set and self.cursor < len(self.events):
                truncated_next = self.events[self.cursor]
                self.drops_emitted += 1
                self.truncated_frames_emitted += 1
                break

        return encode_sse(
            batch,
            truncated_event=truncated_next,
            heartbeat_comment="incident-stream-keepalive",
            multiline_first=not is_subscribe,
        )

    def handle(self, method: str, path: str, headers: dict[str, str], body: Any) -> Any:
        task_path = "/tasks/" + quote(self.plan["task_id"], safe="")
        if method == "POST" and path == "/message:stream":
            return self._emit_stream_segment(is_subscribe=False)
        if method == "GET" and path == task_path:
            return self._current_snapshot()
        if method == "POST" and path == task_path + ":subscribe":
            return self._emit_stream_segment(is_subscribe=True)
        raise AssertionError(f"Unexpected endpoint {method} {path}")


def _build_card() -> dict[str, Any]:
    return make_agent_card(
        "SRE Incident Postmortem Agent",
        [
            {"url": DEFAULT_ORIGIN + "/rpc", "protocolBinding": "JSONRPC", "protocolVersion": "1.0"},
            {"url": DEFAULT_BASE, "protocolBinding": "HTTP+JSON", "protocolVersion": "1.0"},
        ],
        streaming=True,
        description="Generates multi-artifact incident timelines, root causes, and remediation plans.",
    )


def naive_append_recovery(
    transport: RoutedTransport,
    origin: str,
    prompt: str,
    *,
    attempts: int,
) -> dict[str, Any]:
    """Fair naive SSE baseline that appends subscription snapshots instead of replacing state.

    Uses the same agent-card discovery, headers, and SSE frame parser as ``taskstream``,
    differing strictly on the classic reconnect bug: merging snapshot artifact parts via
    append instead of replacing local artifact state.
    """
    iface = discover(transport, origin)
    state: str | None = None
    task_id: str | None = None
    artifacts: dict[str, list[dict[str, Any]]] = {}

    def apply_naive_stream(sse_text: str) -> None:
        nonlocal state, task_id
        for idx, event in enumerate(frames(sse_text)):
            kind, body = next(iter(event.items()))
            if idx == 0 and kind == "task":
                task_id = body["id"]
                state = body["status"]["state"]
                for item in body.get("artifacts", []):
                    aid = item["artifactId"]
                    parts = deepcopy(item["parts"])
                    if aid in artifacts:
                        # Classic reconnect bug: replaying snapshot parts as deltas duplicates chunks.
                        artifacts[aid].extend(parts)
                    else:
                        artifacts[aid] = parts
            elif kind == "statusUpdate":
                state = body["status"]["state"]
            elif kind == "artifactUpdate":
                item = body["artifact"]
                aid = item["artifactId"]
                parts = deepcopy(item["parts"])
                if body.get("append", False) and aid in artifacts:
                    artifacts[aid].extend(parts)
                else:
                    artifacts[aid] = parts

    msg = {"messageId": "naive-1", "role": "ROLE_USER", "parts": [{"text": prompt}]}
    sse_initial = transport(
        "POST",
        iface.url + "/message:stream",
        {"A2A-Version": "1.0", "Accept": "text/event-stream"},
        {"message": msg},
    )
    apply_naive_stream(sse_initial)

    task_path = "/tasks/" + quote(task_id, safe="")
    for _ in range(attempts):
        if state in TERMINAL:
            break
        snap = transport("GET", iface.url + task_path, {"A2A-Version": "1.0"}, None)
        state = snap["status"]["state"]
        if state in TERMINAL:
            for item in snap.get("artifacts", []):
                aid = item["artifactId"]
                artifacts.setdefault(aid, []).extend(deepcopy(item["parts"]))
            break
        sse_sub = transport(
            "POST",
            iface.url + task_path + ":subscribe",
            {"A2A-Version": "1.0", "Accept": "text/event-stream"},
            {},
        )
        apply_naive_stream(sse_sub)

    if state not in TERMINAL:
        raise TimeoutError("Task is still active after bounded recovery")

    return {
        "task_id": task_id,
        "state": state,
        "artifacts": artifacts,
    }


def _total_chars(artifacts: dict[str, list[dict[str, Any]]]) -> int:
    return sum(len(part.get("text", "")) for parts in artifacts.values() for part in parts)


def _total_parts(artifacts: dict[str, list[dict[str, Any]]]) -> int:
    return sum(len(parts) for parts in artifacts.values())


def execute_recovery_from_plan(
    plan: dict[str, Any],
    *,
    drop_indices: Any,
    max_attempts: int = 6,
    drop_first_subscribe_immediately: bool = False,
    include_baseline: bool = True,
) -> dict[str, Any]:
    """Execute a pre-built incident plan through ``taskstream.Client`` and optional naive baseline."""
    plan = _validate_plan(plan)
    max_attempts = require_int(max_attempts, "max_attempts", minimum=1, maximum=100)
    drop_first_subscribe_immediately = require_bool(
        drop_first_subscribe_immediately, "drop_first_subscribe_immediately"
    )
    include_baseline = require_bool(include_baseline, "include_baseline")
    validated_drops = _validate_drop_indices(drop_indices, len(plan["events"]), allow_none=False)
    card = _build_card()
    prompt = f"Generate incident postmortem for {plan['incident_id']}"

    ts_server = _FlakyIncidentServer(
        plan,
        validated_drops,
        drop_first_subscribe_immediately=drop_first_subscribe_immediately,
    )
    ts_transport = RoutedTransport(DEFAULT_ORIGIN, card, ts_server.handle, expected_base=DEFAULT_BASE)
    client = Client(ts_transport, DEFAULT_ORIGIN, attempts=max_attempts)
    task = client.send(prompt)

    reconstructed = deepcopy(task.artifacts)
    ground_truth = plan["ground_truth"]
    gt_digest = canonical_digest(ground_truth)
    ts_digest = canonical_digest(reconstructed)
    gt_parts = _total_parts(ground_truth)
    ts_parts = _total_parts(reconstructed)
    ts_exact = reconstructed == ground_truth
    ts_duplicate_parts = max(0, ts_parts - gt_parts)

    naive_exact = True
    naive_duplicate_parts = 0
    naive_extra_chars = 0
    naive_requests = 0
    naive_digest = gt_digest
    if include_baseline:
        naive_server = _FlakyIncidentServer(
            plan,
            validated_drops,
            drop_first_subscribe_immediately=drop_first_subscribe_immediately,
        )
        naive_transport = RoutedTransport(
            DEFAULT_ORIGIN, card, naive_server.handle, expected_base=DEFAULT_BASE
        )
        naive_out = naive_append_recovery(
            naive_transport, DEFAULT_ORIGIN, prompt, attempts=max_attempts
        )
        naive_artifacts = naive_out["artifacts"]
        naive_digest = canonical_digest(naive_artifacts)
        naive_exact = naive_artifacts == ground_truth
        naive_duplicate_parts = max(0, _total_parts(naive_artifacts) - gt_parts)
        naive_extra_chars = max(0, _total_chars(naive_artifacts) - _total_chars(ground_truth))
        naive_requests = len(naive_transport.calls)

    duplication_reduction_pct = (
        round(((naive_duplicate_parts - ts_duplicate_parts) / naive_duplicate_parts) * 100.0, 2)
        if naive_duplicate_parts > 0
        else 0.0
    )

    artifact_summaries = {
        aid: {
            "part_count": len(reconstructed.get(aid, [])),
            "closed": aid in task.closed,
            "matches_ground_truth": reconstructed.get(aid) == ground_truth[aid],
            "sha256": canonical_digest(reconstructed.get(aid, [])),
        }
        for aid in sorted(ground_truth)
    }

    metrics = {
        "artifact_count": len(ground_truth),
        "total_ground_truth_parts": gt_parts,
        "revisions_applied": ts_server.revisions_observed,
        "artifacts_closed_before_completion": ts_server.early_closures_observed,
        "stream_drops_simulated": ts_server.drops_emitted,
        "truncated_frames_discarded": ts_server.truncated_frames_emitted,
        "taskstream_http_requests": len(ts_transport.calls),
        "naive_http_requests": naive_requests,
        "taskstream_exact_match": ts_exact,
        "taskstream_duplicate_parts": ts_duplicate_parts,
        "naive_exact_match": naive_exact,
        "naive_duplicate_parts": naive_duplicate_parts,
        "naive_extra_chars": naive_extra_chars,
        "duplication_reduction_pct": duplication_reduction_pct,
        "ground_truth_sha256": gt_digest,
        "taskstream_sha256": ts_digest,
        "naive_sha256": naive_digest,
    }

    return {
        "slug": SLUG,
        "title": TITLE,
        "summary": SUMMARY,
        "metrics": metrics,
        "result": {
            "incident_id": plan["incident_id"],
            "task_id": task.task_id,
            "context_id": task.context_id,
            "final_state": task.state,
            "closed_artifacts": sorted(task.closed),
            "artifact_summaries": artifact_summaries,
            "reconstructed_artifacts": reconstructed,
        },
    }


def run_use_case(
    *,
    incident_id: str = "inc-4821",
    chunks_per_artifact: int = 8,
    drop_indices: tuple[int, ...] | list[int] | None = None,
    max_attempts: int = 6,
    drop_first_subscribe_immediately: bool = True,
    seed: int = 42,
) -> dict[str, Any]:
    """Run the multi-artifact flaky stream recovery scenario end-to-end."""
    max_attempts = require_int(max_attempts, "max_attempts", minimum=1, maximum=100)
    drop_first_subscribe_immediately = require_bool(
        drop_first_subscribe_immediately, "drop_first_subscribe_immediately"
    )

    plan = build_incident_stream_plan(
        incident_id=incident_id,
        chunks_per_artifact=chunks_per_artifact,
        seed=seed,
    )
    validated_drops = _validate_drop_indices(drop_indices, len(plan["events"]))
    return execute_recovery_from_plan(
        plan,
        drop_indices=validated_drops,
        max_attempts=max_attempts,
        drop_first_subscribe_immediately=drop_first_subscribe_immediately,
        include_baseline=True,
    )
