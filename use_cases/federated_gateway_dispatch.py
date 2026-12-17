"""Use Case 3: Federated agent gateway discovery, isolation, and bounded-SLA dispatch.

Demonstrates ``taskstream.discovery.discover``, ``taskstream.client.Client``, and
``taskstream.events.Tracker`` routing tenant jobs across heterogeneous A2A agents:
preference-ordered HTTP+JSON 1.0 interface selection, streaming vs. polling fallback,
bounded recovery SLA cutoff (``TimeoutError``), and strict rejection of cross-task
spoofing, cross-context hijacking, closed-artifact appends, and post-terminal tampering.
"""
from __future__ import annotations

from copy import deepcopy
import random
from typing import Any
from urllib.parse import quote

from taskstream.client import Client
from taskstream.events import TERMINAL, frames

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

SLUG = "federated_gateway_dispatch"
TITLE = "Federated Agent Gateway Discovery, Isolation, and SLA Dispatch"
SUMMARY = (
    "Route tenant jobs across heterogeneous A2A agents using preference-ordered "
    "HTTP+JSON discovery, bounded recovery budgets, and strict cross-task and "
    "protocol-violation isolation."
)

VALID_PROFILES = {
    "clean_stream",
    "flaky_stream",
    "polling_fallback",
    "stalled_sla",
    "incompatible_card",
    "cross_task_spoof",
    "cross_context_spoof",
    "closed_artifact_append",
    "post_terminal_tamper",
}

DEFAULT_PROFILE_ORDER = (
    "clean_stream",
    "flaky_stream",
    "polling_fallback",
    "stalled_sla",
    "incompatible_card",
    "cross_task_spoof",
    "cross_context_spoof",
    "closed_artifact_append",
    "post_terminal_tamper",
)


def build_gateway_jobs(count: int = 9, *, seed: int = 42) -> list[dict[str, Any]]:
    """Generate a deterministic heterogeneous fleet of tenant gateway dispatch jobs."""
    count = require_int(count, "count", minimum=1, maximum=500)
    seed = require_int(seed, "seed")
    rng = random.Random(seed)
    tenants = ("acme-fin", "northwind-ops", "helios-bio", "meridian-pay")

    jobs: list[dict[str, Any]] = []
    for idx in range(count):
        profile = DEFAULT_PROFILE_ORDER[idx % len(DEFAULT_PROFILE_ORDER)]
        tenant = tenants[(idx + rng.randint(0, len(tenants) - 1)) % len(tenants)]
        jobs.append(
            {
                "job_id": f"job-{idx + 1:03d}",
                "tenant": tenant,
                "profile": profile,
                "payload": f"Analyze telemetry batch #{idx + 1} for {tenant}",
            }
        )
    return jobs


def _validate_jobs(jobs: Any) -> list[dict[str, Any]]:
    if isinstance(jobs, (str, bytes, dict)):
        raise ValueError("jobs must be a non-empty list of job dictionaries")
    try:
        items = list(jobs)
    except TypeError as exc:
        raise ValueError("jobs must be a non-empty list of job dictionaries") from exc
    if not items:
        raise ValueError("jobs must not be empty")

    validated: list[dict[str, Any]] = []
    seen: set[str] = set()
    for idx, raw in enumerate(items):
        if not isinstance(raw, dict):
            raise ValueError(f"jobs[{idx}] must be a dict")
        jid = require_non_empty_str(raw.get("job_id"), f"jobs[{idx}].job_id")
        if jid in seen:
            raise ValueError(f"Duplicate job_id: {jid!r}")
        seen.add(jid)
        tenant = require_non_empty_str(raw.get("tenant"), f"jobs[{idx}].tenant")
        profile = require_non_empty_str(raw.get("profile"), f"jobs[{idx}].profile")
        if profile not in VALID_PROFILES:
            raise ValueError(
                f"jobs[{idx}].profile must be one of {sorted(VALID_PROFILES)}, got {profile!r}"
            )
        payload = require_non_empty_str(raw.get("payload", f"Run {jid}"), f"jobs[{idx}].payload")
        validated.append(
            {
                "job_id": jid,
                "tenant": tenant,
                "profile": profile,
                "payload": payload,
            }
        )
    return validated


def _make_job_environment(job: dict[str, Any]) -> tuple[str, str | None, dict[str, Any], Any]:
    """Create deterministic agent card and server handler for one gateway job."""
    host_label = "agent-" + canonical_digest(job["job_id"])[:12]
    origin = f"https://{host_label}.agents.example"
    primary_url = origin + "/a2a/primary"
    backup_url = origin + "/a2a/backup"
    profile = job["profile"]
    task_id = f"task-{job['job_id']}"
    context_id = f"tenant-{job['tenant']}"

    if profile == "incompatible_card":
        card = make_agent_card(
            f"Legacy Agent {job['job_id']}",
            [
                {"url": origin + "/rpc", "protocolBinding": "JSONRPC", "protocolVersion": "1.0"},
                {"url": origin + "/grpc", "protocolBinding": "gRPC", "protocolVersion": "1.0"},
                {"url": origin + "/legacy", "protocolBinding": "HTTP+JSON", "protocolVersion": "0.9"},
            ],
            streaming=True,
        )
        expected_base = None
    else:
        streaming_cap = profile not in {"polling_fallback", "stalled_sla"}
        if profile in {"clean_stream", "polling_fallback", "stalled_sla"}:
            interfaces = [
                {"url": primary_url, "protocolBinding": "HTTP+JSON", "protocolVersion": "1.0"},
                {"url": backup_url, "protocolBinding": "HTTP+JSON", "protocolVersion": "1.0"},
            ]
        else:
            interfaces = [
                {"url": origin + "/rpc", "protocolBinding": "JSONRPC", "protocolVersion": "1.0"},
                {"url": origin + "/old", "protocolBinding": "HTTP+JSON", "protocolVersion": "0.9"},
                {"url": primary_url, "protocolBinding": "HTTP+JSON", "protocolVersion": "1.0"},
                {"url": backup_url, "protocolBinding": "HTTP+JSON", "protocolVersion": "1.0"},
            ]
        card = make_agent_card(
            f"Agent {job['job_id']}",
            interfaces,
            streaming=streaming_cap,
        )
        expected_base = primary_url

    state_box = {"step": 0}

    def handler(method: str, path: str, headers: dict[str, str], body: Any) -> Any:
        task_path = "/tasks/" + quote(task_id, safe="")
        part1 = [{"text": f"[{job['tenant']}] chunk-1 for {job['job_id']}."}]
        part2 = [{"text": " chunk-2 verified."}]

        if profile == "clean_stream":
            if method == "POST" and path == "/message:stream":
                return encode_sse(
                    [
                        {"task": make_task_snapshot(task_id, context_id, "TASK_STATE_WORKING", [])},
                        make_artifact_update(task_id, context_id, "result", part1, append=False),
                        make_artifact_update(task_id, context_id, "result", part2, append=True, last_chunk=True),
                        make_status_update(task_id, context_id, "TASK_STATE_COMPLETED"),
                    ]
                )

        if profile == "flaky_stream":
            if method == "POST" and path == "/message:stream":
                return encode_sse(
                    [
                        {"task": make_task_snapshot(task_id, context_id, "TASK_STATE_WORKING", [])},
                        make_artifact_update(task_id, context_id, "result", part1, append=False),
                    ],
                    truncated_event=make_artifact_update(task_id, context_id, "result", part2, append=True),
                )
            if method == "GET" and path == task_path:
                return make_task_snapshot(
                    task_id, context_id, "TASK_STATE_WORKING", [{"artifactId": "result", "parts": part1}]
                )
            if method == "POST" and path == task_path + ":subscribe":
                return encode_sse(
                    [
                        {
                            "task": make_task_snapshot(
                                task_id,
                                context_id,
                                "TASK_STATE_WORKING",
                                [{"artifactId": "result", "parts": part1}],
                            )
                        },
                        make_artifact_update(task_id, context_id, "result", part2, append=True, last_chunk=True),
                        make_status_update(task_id, context_id, "TASK_STATE_COMPLETED"),
                    ]
                )

        if profile == "polling_fallback":
            if method == "POST" and path == "/message:send":
                return {"task": make_task_snapshot(task_id, context_id, "TASK_STATE_WORKING", [])}
            if method == "GET" and path == task_path:
                state_box["step"] += 1
                if state_box["step"] == 1:
                    return make_task_snapshot(
                        task_id, context_id, "TASK_STATE_WORKING", [{"artifactId": "result", "parts": part1}]
                    )
                return make_task_snapshot(
                    task_id,
                    context_id,
                    "TASK_STATE_COMPLETED",
                    [{"artifactId": "result", "parts": part1 + part2}],
                )

        if profile == "stalled_sla":
            if method == "POST" and path == "/message:send":
                return {"task": make_task_snapshot(task_id, context_id, "TASK_STATE_WORKING", [])}
            if method == "GET" and path == task_path:
                return make_task_snapshot(
                    task_id, context_id, "TASK_STATE_WORKING", [{"artifactId": "result", "parts": part1}]
                )

        if profile == "cross_task_spoof":
            if method == "POST" and path == "/message:stream":
                return encode_sse(
                    [
                        {"task": make_task_snapshot(task_id, context_id, "TASK_STATE_WORKING", [])},
                        make_artifact_update(task_id, context_id, "result", part1, append=False),
                        make_artifact_update(
                            f"{task_id}-rogue",
                            context_id,
                            "result",
                            [{"text": " LEAKED-CROSS-TASK-SECRET"}],
                            append=True,
                        ),
                        make_status_update(task_id, context_id, "TASK_STATE_COMPLETED"),
                    ]
                )

        if profile == "cross_context_spoof":
            if method == "POST" and path == "/message:stream":
                return encode_sse(
                    [
                        {"task": make_task_snapshot(task_id, context_id, "TASK_STATE_WORKING", [])},
                        make_artifact_update(task_id, context_id, "result", part1, append=False),
                        make_status_update(task_id, f"{context_id}-rogue", "TASK_STATE_COMPLETED"),
                    ]
                )

        if profile == "closed_artifact_append":
            if method == "POST" and path == "/message:stream":
                return encode_sse(
                    [
                        {"task": make_task_snapshot(task_id, context_id, "TASK_STATE_WORKING", [])},
                        make_artifact_update(task_id, context_id, "result", part1, append=False, last_chunk=True),
                        make_artifact_update(
                            task_id,
                            context_id,
                            "result",
                            [{"text": " ILLEGAL-POST-CLOSE-APPEND"}],
                            append=True,
                        ),
                        make_status_update(task_id, context_id, "TASK_STATE_COMPLETED"),
                    ]
                )

        if profile == "post_terminal_tamper":
            if method == "POST" and path == "/message:stream":
                return encode_sse(
                    [
                        {"task": make_task_snapshot(task_id, context_id, "TASK_STATE_WORKING", [])},
                        make_artifact_update(task_id, context_id, "result", part1, append=False, last_chunk=True),
                        make_status_update(task_id, context_id, "TASK_STATE_COMPLETED"),
                        make_artifact_update(
                            task_id,
                            context_id,
                            "result",
                            [{"text": " TAMPERED-AFTER-COMPLETE"}],
                            append=False,
                        ),
                    ]
                )

        raise AssertionError(f"Unexpected call {method} {path} for profile {profile}")

    return origin, expected_base, card, handler


def _permissive_baseline_job(job: dict[str, Any], sla_attempts: int) -> dict[str, Any]:
    """Fair permissive gateway baseline lacking strict binding, identity, lock, and SLA guards."""
    origin, expected_base, card, handler = _make_job_environment(job)
    # Permissive transport skips strict header checks so baseline behavior can be measured fairly.
    transport = RoutedTransport(origin, card, handler, expected_base=expected_base, strict_headers=False)
    fetched_card = transport("GET", origin + "/.well-known/agent-card.json", {}, None)

    # Naive discovery: picks first interface mentioning JSON regardless of binding/version.
    chosen = None
    for entry in fetched_card.get("supportedInterfaces", []):
        if "JSON" in entry.get("protocolBinding", ""):
            chosen = entry["url"].rstrip("/")
            break

    correct_interface = (
        (job["profile"] == "incompatible_card" and chosen is None)
        or (job["profile"] != "incompatible_card" and chosen == origin + "/a2a/primary")
    )
    if job["profile"] == "incompatible_card":
        return {
            "correct_interface": correct_interface,
            "tenant_breach": False,
            "violation_leaked": False,
            "requests": len(transport.calls),
        }

    # Even if pointed at the real HTTP+JSON endpoint, permissive reducer skips identity/close/terminal checks.
    base = origin + "/a2a/primary"
    streaming = fetched_card.get("capabilities", {}).get("streaming") is True
    msg = {"messageId": "base-1", "role": "ROLE_USER", "parts": [{"text": job["payload"]}]}
    artifacts: dict[str, list[dict[str, Any]]] = {}
    closed_seen: set[str] = set()
    state = "TASK_STATE_WORKING"
    task_id = f"task-{job['job_id']}"
    task_path = "/tasks/" + quote(task_id, safe="")
    tenant_breach = False
    violation_leaked = False

    def fold_permissive(sse_text: str) -> None:
        nonlocal state, tenant_breach, violation_leaked
        for idx, ev in enumerate(frames(sse_text)):
            kind, body = next(iter(ev.items()))
            if idx == 0 and kind == "task":
                state = body["status"]["state"]
                closed_seen.clear()
                for item in body.get("artifacts", []):
                    artifacts[item["artifactId"]] = deepcopy(item["parts"])
            elif kind == "statusUpdate":
                if body.get("contextId") != f"tenant-{job['tenant']}":
                    tenant_breach = True
                    violation_leaked = True
                state = body["status"]["state"]
            elif kind == "artifactUpdate":
                if body.get("taskId") != task_id:
                    tenant_breach = True
                    violation_leaked = True
                if state in TERMINAL:
                    violation_leaked = True
                item = body["artifact"]
                aid = item["artifactId"]
                if body.get("append", False) and aid in artifacts:
                    if aid in closed_seen:
                        violation_leaked = True
                    artifacts[aid].extend(deepcopy(item["parts"]))
                else:
                    artifacts[aid] = deepcopy(item["parts"])
                    closed_seen.discard(aid)
                if body.get("lastChunk", False):
                    closed_seen.add(aid)

    if streaming:
        sse = transport("POST", base + "/message:stream", {"A2A-Version": "1.0", "Accept": "text/event-stream"}, {"message": msg})
        fold_permissive(sse)
        if state not in TERMINAL:
            transport("GET", base + task_path, {"A2A-Version": "1.0"}, None)
            sub = transport("POST", base + task_path + ":subscribe", {"A2A-Version": "1.0", "Accept": "text/event-stream"}, {})
            fold_permissive(sub)
    else:
        transport("POST", base + "/message:send", {"A2A-Version": "1.0"}, {"message": msg})
        # Unbounded/over-budget polling loop (capped at 4x SLA so benchmark remains finite).
        for _ in range(sla_attempts * 4):
            snap = transport("GET", base + task_path, {"A2A-Version": "1.0"}, None)
            state = snap["status"]["state"]
            if state in TERMINAL:
                break

    return {
        "correct_interface": correct_interface,
        "tenant_breach": tenant_breach,
        "violation_leaked": violation_leaked,
        "requests": len(transport.calls),
    }


def _run_permissive_baseline_job(job: dict[str, Any], sla_attempts: int) -> dict[str, Any]:
    """Lean permissive baseline helper without audit-flag bookkeeping for symmetric benchmarks."""
    origin, expected_base, card, handler = _make_job_environment(job)
    transport = RoutedTransport(origin, card, handler, expected_base=expected_base, strict_headers=False)
    fetched_card = transport("GET", origin + "/.well-known/agent-card.json", {}, None)
    if expected_base is None:
        return {"status": "incompatible", "requests": len(transport.calls)}

    base = expected_base
    streaming = fetched_card.get("capabilities", {}).get("streaming") is True
    msg = {"messageId": "base-1", "role": "ROLE_USER", "parts": [{"text": job["payload"]}]}
    artifacts: dict[str, list[dict[str, Any]]] = {}
    state = "TASK_STATE_WORKING"
    task_id = f"task-{job['job_id']}"
    task_path = "/tasks/" + quote(task_id, safe="")

    def fold_lean(sse_text: str) -> None:
        nonlocal state
        for idx, ev in enumerate(frames(sse_text)):
            kind, body = next(iter(ev.items()))
            if idx == 0 and kind == "task":
                state = body["status"]["state"]
                for item in body.get("artifacts", []):
                    artifacts[item["artifactId"]] = deepcopy(item["parts"])
            elif kind == "statusUpdate":
                state = body["status"]["state"]
            elif kind == "artifactUpdate":
                item = body["artifact"]
                aid = item["artifactId"]
                if body.get("append", False) and aid in artifacts:
                    artifacts[aid].extend(deepcopy(item["parts"]))
                else:
                    artifacts[aid] = deepcopy(item["parts"])

    if streaming:
        sse = transport("POST", base + "/message:stream", {"A2A-Version": "1.0", "Accept": "text/event-stream"}, {"message": msg})
        fold_lean(sse)
        if state not in TERMINAL:
            transport("GET", base + task_path, {"A2A-Version": "1.0"}, None)
            sub = transport("POST", base + task_path + ":subscribe", {"A2A-Version": "1.0", "Accept": "text/event-stream"}, {})
            fold_lean(sub)
    else:
        transport("POST", base + "/message:send", {"A2A-Version": "1.0"}, {"message": msg})
        for _ in range(sla_attempts * 4):
            snap = transport("GET", base + task_path, {"A2A-Version": "1.0"}, None)
            state = snap["status"]["state"]
            if state in TERMINAL:
                break

    return {"status": state, "requests": len(transport.calls)}


def _run_taskstream_job(job: dict[str, Any], sla_attempts: int) -> dict[str, Any]:
    """Lean protocol-only dispatch helper used by symmetric benchmarks."""
    origin, expected_base, card, handler = _make_job_environment(job)
    transport = RoutedTransport(origin, card, handler, expected_base=expected_base)
    status = "completed"
    try:
        client = Client(transport, origin, attempts=sla_attempts)
        client.send(job["payload"])
    except TimeoutError:
        status = "timed_out_within_sla"
    except ValueError as exc:
        if "No compatible A2A 1.0 HTTP+JSON interface" in str(exc):
            status = "incompatible_interface_rejected"
        else:
            status = "protocol_violation_blocked"
    return {"status": status, "requests": len(transport.calls)}


def execute_gateway_batch(
    jobs: list[dict[str, Any]],
    *,
    sla_attempts: int = 2,
    include_baseline: bool = True,
) -> dict[str, Any]:
    """Dispatch validated jobs through ``taskstream`` with strict discovery, SLA, and isolation checks."""
    sla_attempts = require_int(sla_attempts, "sla_attempts", minimum=1, maximum=50)
    include_baseline = require_bool(include_baseline, "include_baseline")
    jobs = _validate_jobs(jobs)
    ledger: list[dict[str, Any]] = []
    completed = 0
    timed_out = 0
    incompatible = 0
    violations_blocked = 0
    ts_correct_interfaces = 0
    ts_tenant_breaches = 0
    ts_total_requests = 0
    ts_stalled_requests = 0

    base_correct_interfaces = 0
    base_tenant_breaches = 0
    base_violations_leaked = 0
    base_total_requests = 0
    base_stalled_requests = 0

    for job in jobs:
        origin, expected_base, card, handler = _make_job_environment(job)
        transport = RoutedTransport(origin, card, handler, expected_base=expected_base)

        status = "unknown"
        selected_url: str | None = None
        selected_streaming: bool | None = None
        error_detail: str | None = None
        final_text = ""

        try:
            # Explicitly exercise discover() preference order before Client construction as well,
            # via Client.__init__ calling discover() internally.
            client = Client(transport, origin, attempts=sla_attempts)
            selected_url = client.interface.url
            selected_streaming = client.interface.streaming
            if expected_base is not None and selected_url == expected_base:
                ts_correct_interfaces += 1
            task = client.send(job["payload"])
            status = "completed"
            completed += 1
            final_text = "".join(p.get("text", "") for p in task.artifacts.get("result", []))
            if job["profile"] in {"cross_task_spoof", "cross_context_spoof"}:
                ts_tenant_breaches += 1
        except TimeoutError as exc:
            status = "timed_out_within_sla"
            timed_out += 1
            ts_stalled_requests += len(transport.calls)
            error_detail = str(exc)
        except ValueError as exc:
            msg = str(exc)
            if "No compatible A2A 1.0 HTTP+JSON interface" in msg:
                status = "incompatible_interface_rejected"
                incompatible += 1
                if expected_base is None:
                    ts_correct_interfaces += 1
            else:
                status = "protocol_violation_blocked"
                violations_blocked += 1
            error_detail = msg

        ts_total_requests += len(transport.calls)

        if include_baseline:
            base = _permissive_baseline_job(job, sla_attempts)
            if base["correct_interface"]:
                base_correct_interfaces += 1
            if base["tenant_breach"]:
                base_tenant_breaches += 1
            if base["violation_leaked"]:
                base_violations_leaked += 1
            base_total_requests += base["requests"]
            if job["profile"] == "stalled_sla":
                base_stalled_requests += base["requests"]

        ledger.append(
            {
                "job_id": job["job_id"],
                "tenant": job["tenant"],
                "profile": job["profile"],
                "status": status,
                "selected_url": selected_url,
                "streaming": selected_streaming,
                "http_requests": len(transport.calls),
                "output_text": final_text,
                "error_detail": error_detail,
            }
        )

    total = len(jobs)
    metrics = {
        "jobs_total": total,
        "completed_jobs": completed,
        "timed_out_within_sla": timed_out,
        "incompatible_cards_rejected": incompatible,
        "protocol_violations_blocked": violations_blocked,
        "interface_selection_accuracy_taskstream": round(ts_correct_interfaces / total, 4),
        "interface_selection_accuracy_baseline": round(base_correct_interfaces / total, 4) if include_baseline else 0.0,
        "tenant_isolation_breaches_taskstream": ts_tenant_breaches,
        "tenant_isolation_breaches_baseline": base_tenant_breaches,
        "protocol_violations_leaked_baseline": base_violations_leaked,
        "stalled_requests_taskstream": ts_stalled_requests,
        "stalled_requests_baseline": base_stalled_requests,
        "total_http_requests_taskstream": ts_total_requests,
        "total_http_requests_baseline": base_total_requests,
        "ledger_digest": canonical_digest(ledger),
    }

    return {
        "slug": SLUG,
        "title": TITLE,
        "summary": SUMMARY,
        "metrics": metrics,
        "result": {
            "sla_attempts": sla_attempts,
            "ledger": ledger,
        },
    }


def run_use_case(
    *,
    jobs: list[dict[str, Any]] | None = None,
    job_count: int = 9,
    sla_attempts: int = 2,
    seed: int = 42,
) -> dict[str, Any]:
    """Run the federated multi-agent gateway dispatch scenario end-to-end."""
    sla_attempts = require_int(sla_attempts, "sla_attempts", minimum=1, maximum=50)
    if jobs is None:
        raw_jobs = build_gateway_jobs(count=job_count, seed=seed)
    else:
        raw_jobs = jobs
    validated = _validate_jobs(raw_jobs)
    return execute_gateway_batch(validated, sla_attempts=sla_attempts, include_baseline=True)
