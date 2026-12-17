"""Use Case 2: Multi-turn change approval workflow with AUTH_REQUIRED and INPUT_REQUIRED gates.

Demonstrates ``taskstream.Client`` driving human-in-the-loop approval tasks across
both SSE streaming (including stream interruption before a pause) and polling-only
fallback, preserving ``taskId`` and ``contextId`` correlation on resume turns,
handling standalone immediate ``message`` replies, and enforcing terminal state locks.
"""
from __future__ import annotations

from copy import deepcopy
import random
from typing import Any
from urllib.parse import quote

from taskstream.client import Client
from taskstream.discovery import discover
from taskstream.events import TERMINAL, Tracker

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

SLUG = "paused_approval_workflow"
TITLE = "Multi-Turn Change Approval with Auth and Input Gates"
SUMMARY = (
    "Orchestrate multi-turn A2A change-control tasks across AUTH_REQUIRED and "
    "INPUT_REQUIRED pauses over streaming and polling transports while preserving "
    "task correlation and terminal immutability."
)

DEFAULT_ORIGIN = "https://deploy-control.example"
DEFAULT_BASE = DEFAULT_ORIGIN + "/api/v1"
VALID_DECISIONS = {"approve", "reject", "cancel", "fail"}
EXPECTED_TERMINAL_BY_DECISION = {
    "approve": "TASK_STATE_COMPLETED",
    "reject": "TASK_STATE_REJECTED",
    "cancel": "TASK_STATE_CANCELED",
    "fail": "TASK_STATE_FAILED",
}


def build_approval_tickets(count: int = 5, *, seed: int = 42) -> list[dict[str, Any]]:
    """Generate a deterministic batch of production change-control tickets."""
    count = require_int(count, "count", minimum=1, maximum=500)
    seed = require_int(seed, "seed")
    rng = random.Random(seed)
    services = (
        "ledger-db",
        "payments-gateway",
        "edge-waf",
        "redis-session",
        "search-index",
        "identity-idp",
    )
    templates = (
        {
            "streaming": True,
            "require_auth": True,
            "require_input": True,
            "drop_before_auth": True,
            "poll_steps": 0,
            "decision": "approve",
            "fast_path_message": False,
        },
        {
            "streaming": False,
            "require_auth": True,
            "require_input": True,
            "drop_before_auth": False,
            "poll_steps": 2,
            "decision": "approve",
            "fast_path_message": False,
        },
        {
            "streaming": True,
            "require_auth": True,
            "require_input": True,
            "drop_before_auth": False,
            "poll_steps": 0,
            "decision": "reject",
            "fast_path_message": False,
        },
        {
            "streaming": True,
            "require_auth": True,
            "require_input": False,
            "drop_before_auth": False,
            "poll_steps": 0,
            "decision": "cancel",
            "fast_path_message": False,
        },
        {
            "streaming": True,
            "require_auth": False,
            "require_input": False,
            "drop_before_auth": False,
            "poll_steps": 0,
            "decision": "approve",
            "fast_path_message": True,
        },
    )

    tickets: list[dict[str, Any]] = []
    for idx in range(count):
        tpl = deepcopy(templates[idx % len(templates)])
        svc = services[(idx + rng.randint(0, len(services) - 1)) % len(services)]
        tickets.append(
            {
                "ticket_id": f"chg-{101 + idx}",
                "service": svc,
                "change_summary": f"Apply config revision r{10 + idx} on {svc}",
                **tpl,
            }
        )
    return tickets


def _validate_tickets(tickets: Any) -> list[dict[str, Any]]:
    if isinstance(tickets, (str, bytes, dict)):
        raise ValueError("tickets must be a non-empty list of ticket dictionaries")
    try:
        items = list(tickets)
    except TypeError as exc:
        raise ValueError("tickets must be a non-empty list of ticket dictionaries") from exc
    if not items:
        raise ValueError("tickets must not be empty")

    validated: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for idx, raw in enumerate(items):
        if not isinstance(raw, dict):
            raise ValueError(f"tickets[{idx}] must be a dict")
        tid = require_non_empty_str(raw.get("ticket_id"), f"tickets[{idx}].ticket_id")
        if tid in seen_ids:
            raise ValueError(f"Duplicate ticket_id: {tid!r}")
        seen_ids.add(tid)
        service = require_non_empty_str(raw.get("service"), f"tickets[{idx}].service")
        summary = require_non_empty_str(
            raw.get("change_summary", f"Change for {service}"),
            f"tickets[{idx}].change_summary",
        )
        streaming = require_bool(raw.get("streaming", True), f"tickets[{idx}].streaming")
        require_auth = require_bool(raw.get("require_auth", True), f"tickets[{idx}].require_auth")
        require_input = require_bool(raw.get("require_input", True), f"tickets[{idx}].require_input")
        drop_before_auth = require_bool(
            raw.get("drop_before_auth", False), f"tickets[{idx}].drop_before_auth"
        )
        fast_path = require_bool(
            raw.get("fast_path_message", False), f"tickets[{idx}].fast_path_message"
        )
        poll_steps = require_int(raw.get("poll_steps", 0), f"tickets[{idx}].poll_steps", minimum=0, maximum=20)
        decision = require_non_empty_str(raw.get("decision", "approve"), f"tickets[{idx}].decision")
        if decision not in VALID_DECISIONS:
            raise ValueError(
                f"tickets[{idx}].decision must be one of {sorted(VALID_DECISIONS)}, got {decision!r}"
            )
        validated.append(
            {
                "ticket_id": tid,
                "service": service,
                "change_summary": summary,
                "streaming": streaming,
                "require_auth": require_auth,
                "require_input": require_input,
                "drop_before_auth": drop_before_auth,
                "poll_steps": poll_steps,
                "decision": decision,
                "fast_path_message": fast_path,
            }
        )
    return validated


class _ChangeControlServer:
    """Stateful offline A2A server enforcing auth/input gates and taskId/contextId correlation."""

    def __init__(self, ticket: dict[str, Any]) -> None:
        self.ticket = ticket
        self.task_id = f"task-{ticket['ticket_id']}"
        self.context_id = f"ctx-{ticket['service']}"
        self.stage = "init"
        self.polls_remaining = 0
        self.state = "TASK_STATE_WORKING"
        self.artifacts: dict[str, list[dict[str, Any]]] = {}
        self.orphaned_requests = 0
        self.correlated_resumes = 0

    def _snapshot(self) -> dict[str, Any]:
        arts = [
            {"artifactId": aid, "parts": deepcopy(parts)}
            for aid, parts in self.artifacts.items()
        ]
        return make_task_snapshot(self.task_id, self.context_id, self.state, arts)

    def _next_pause_or_terminal_after_start(self) -> str:
        if self.ticket["require_auth"]:
            self.stage = "awaiting_auth"
            return "TASK_STATE_AUTH_REQUIRED"
        if self.ticket["require_input"]:
            self.stage = "awaiting_input"
            return "TASK_STATE_INPUT_REQUIRED"
        self.stage = "terminal"
        return EXPECTED_TERMINAL_BY_DECISION[self.ticket["decision"]]

    def _handle_initial(self, streaming: bool) -> Any:
        if self.ticket["fast_path_message"]:
            self.stage = "terminal"
            msg = {
                "messageId": f"agent-{self.ticket['ticket_id']}",
                "role": "ROLE_AGENT",
                "parts": [
                    {
                        "text": f"No-op drift check passed for {self.ticket['service']}.",
                        "data": {"ticket_id": self.ticket["ticket_id"], "drift_detected": False},
                    }
                ],
            }
            return encode_sse([{"message": msg}]) if streaming else {"message": msg}

        plan_parts = [
            {
                "text": f"Plan for {self.ticket['ticket_id']}: {self.ticket['change_summary']}.",
                "data": {"ticket_id": self.ticket["ticket_id"], "service": self.ticket["service"]},
            }
        ]
        self.artifacts["change_plan"] = deepcopy(plan_parts)
        next_state = self._next_pause_or_terminal_after_start()

        if not streaming:
            self.state = "TASK_STATE_WORKING"
            self.polls_remaining = max(1, self.ticket["poll_steps"])
            self._target_state = next_state
            return {"task": self._snapshot()}

        if self.ticket["drop_before_auth"] and next_state == "TASK_STATE_AUTH_REQUIRED":
            # Server advances to AUTH_REQUIRED, but SSE drops mid-frame before client receives it.
            start_snap = make_task_snapshot(self.task_id, self.context_id, "TASK_STATE_WORKING", [])
            plan_ev = make_artifact_update(
                self.task_id, self.context_id, "change_plan", plan_parts, append=False, last_chunk=False
            )
            pause_ev = make_status_update(self.task_id, self.context_id, next_state)
            self.state = next_state
            return encode_sse([{"task": start_snap}, plan_ev], truncated_event=pause_ev)

        start_snap = make_task_snapshot(self.task_id, self.context_id, "TASK_STATE_WORKING", [])
        plan_ev = make_artifact_update(
            self.task_id, self.context_id, "change_plan", plan_parts, append=False, last_chunk=True
        )
        self.state = next_state
        events: list[dict[str, Any]] = [{"task": start_snap}, plan_ev]
        if next_state in TERMINAL:
            receipt = [{"text": f"Executed {self.ticket['ticket_id']} -> {next_state}"}]
            self.artifacts["execution_receipt"] = deepcopy(receipt)
            events.append(
                make_artifact_update(
                    self.task_id, self.context_id, "execution_receipt", receipt, append=False, last_chunk=True
                )
            )
        events.append(make_status_update(self.task_id, self.context_id, next_state))
        return encode_sse(events)

    def _handle_resume(self, msg: dict[str, Any], streaming: bool) -> Any:
        if msg.get("taskId") != self.task_id or msg.get("contextId") != self.context_id:
            self.orphaned_requests += 1
            raise ValueError("Resume message missing matching taskId/contextId")

        self.correlated_resumes += 1
        user_text = msg["parts"][0]["text"]

        if self.stage == "awaiting_auth":
            if user_text.startswith("cancel:"):
                self.stage = "terminal"
                next_state = "TASK_STATE_CANCELED"
                notice = [{"text": f"Canceled before authorization: {user_text}"}]
                self.artifacts["audit_receipt"] = deepcopy(notice)
                if not streaming:
                    self.state = "TASK_STATE_WORKING"
                    self.polls_remaining = max(1, self.ticket["poll_steps"])
                    self._target_state = next_state
                    return {"task": make_task_snapshot(self.task_id, self.context_id, "TASK_STATE_WORKING", [])}
                snap = make_task_snapshot(
                    self.task_id,
                    self.context_id,
                    "TASK_STATE_WORKING",
                    [{"artifactId": "change_plan", "parts": deepcopy(self.artifacts["change_plan"])}],
                )
                self.state = next_state
                return encode_sse(
                    [
                        {"task": snap},
                        make_artifact_update(
                            self.task_id, self.context_id, "audit_receipt", notice, append=False, last_chunk=True
                        ),
                        make_status_update(self.task_id, self.context_id, next_state),
                    ]
                )

            preflight_parts = [
                {
                    "text": f"Authorization accepted ({user_text}); preflight checks passed for {self.ticket['service']}.",
                    "data": {"auth_verified": True, "service": self.ticket["service"]},
                }
            ]
            self.artifacts["preflight_report"] = deepcopy(preflight_parts)
            if self.ticket["require_input"]:
                self.stage = "awaiting_input"
                next_state = "TASK_STATE_INPUT_REQUIRED"
            else:
                self.stage = "terminal"
                next_state = EXPECTED_TERMINAL_BY_DECISION[self.ticket["decision"]]

            if not streaming:
                self.state = "TASK_STATE_WORKING"
                self.polls_remaining = max(1, self.ticket["poll_steps"])
                self._target_state = next_state
                return {"task": self._snapshot()}

            snap = make_task_snapshot(
                self.task_id,
                self.context_id,
                "TASK_STATE_WORKING",
                [{"artifactId": "change_plan", "parts": deepcopy(self.artifacts["change_plan"])}],
            )
            self.state = next_state
            return encode_sse(
                [
                    {"task": snap},
                    make_artifact_update(
                        self.task_id, self.context_id, "preflight_report", preflight_parts, append=False, last_chunk=True
                    ),
                    make_status_update(self.task_id, self.context_id, next_state),
                ]
            )

        if self.stage == "awaiting_input":
            self.stage = "terminal"
            next_state = EXPECTED_TERMINAL_BY_DECISION[self.ticket["decision"]]
            receipt_parts = [
                {
                    "text": f"Decision '{self.ticket['decision']}' recorded ({user_text}); terminal={next_state}.",
                    "data": {
                        "ticket_id": self.ticket["ticket_id"],
                        "decision": self.ticket["decision"],
                        "terminal_state": next_state,
                    },
                }
            ]
            self.artifacts["audit_receipt"] = deepcopy(receipt_parts)
            if not streaming:
                self.state = "TASK_STATE_WORKING"
                self.polls_remaining = max(1, self.ticket["poll_steps"])
                self._target_state = next_state
                return {"task": self._snapshot()}

            snap = make_task_snapshot(
                self.task_id,
                self.context_id,
                "TASK_STATE_WORKING",
                [
                    {"artifactId": aid, "parts": deepcopy(parts)}
                    for aid, parts in self.artifacts.items()
                    if aid != "audit_receipt"
                ],
            )
            self.state = next_state
            return encode_sse(
                [
                    {"task": snap},
                    make_artifact_update(
                        self.task_id, self.context_id, "audit_receipt", receipt_parts, append=False, last_chunk=True
                    ),
                    make_status_update(self.task_id, self.context_id, next_state),
                ]
            )

        raise AssertionError(f"Unexpected resume in stage {self.stage}")

    def handle(self, method: str, path: str, headers: dict[str, str], body: Any) -> Any:
        if method == "POST" and path in ("/message:stream", "/message:send"):
            streaming = path.endswith(":stream")
            if streaming and not self.ticket["streaming"]:
                raise AssertionError("Streaming endpoint called on polling-only agent")
            if not streaming and self.ticket["streaming"]:
                raise AssertionError("Polling endpoint called on streaming-capable agent")
            msg = body["message"]
            if self.stage == "init":
                return self._handle_initial(streaming)
            return self._handle_resume(msg, streaming)
        task_path = "/tasks/" + quote(self.task_id, safe="")
        if method == "GET" and path == task_path:
            if not self.ticket["streaming"] and self.polls_remaining > 0:
                self.polls_remaining -= 1
                if self.polls_remaining == 0:
                    self.state = self._target_state
            return self._snapshot()
        if method == "POST" and path == task_path + ":subscribe":
            return encode_sse([{"task": self._snapshot()}])
        raise AssertionError(f"Unexpected endpoint {method} {path}")


def _card_for_ticket(ticket: dict[str, Any]) -> dict[str, Any]:
    return make_agent_card(
        f"Change Control Agent ({ticket['service']})",
        [
            {"url": DEFAULT_ORIGIN + "/rpc", "protocolBinding": "JSONRPC", "protocolVersion": "1.0"},
            {"url": DEFAULT_BASE, "protocolBinding": "HTTP+JSON", "protocolVersion": "1.0"},
        ],
        streaming=ticket["streaming"],
    )


def _response_for_pause(state: str, ticket: dict[str, Any]) -> str:
    if state == "TASK_STATE_AUTH_REQUIRED":
        if ticket["decision"] == "cancel" and not ticket["require_input"]:
            return f"cancel:window-deferred-{ticket['ticket_id']}"
        return f"auth:mfa-token-{ticket['ticket_id']}"
    if state == "TASK_STATE_INPUT_REQUIRED":
        return f"{ticket['decision']}:operator-signoff-{ticket['ticket_id']}"
    raise ValueError(f"Unsupported pause state: {state}")


def _stateless_baseline_ticket(ticket: dict[str, Any], max_attempts: int) -> dict[str, Any]:
    """Fair naive baseline: submits requests without preserving taskId/contextId on resume."""
    server = _ChangeControlServer(ticket)
    card = _card_for_ticket(ticket)
    transport = RoutedTransport(DEFAULT_ORIGIN, card, server.handle, expected_base=DEFAULT_BASE)
    iface = discover(transport, DEFAULT_ORIGIN)
    tracker = Tracker()
    init_msg = {"messageId": "stateless-1", "role": "ROLE_USER", "parts": [{"text": ticket["change_summary"]}]}

    if iface.streaming:
        sse = transport(
            "POST",
            iface.url + "/message:stream",
            {"A2A-Version": "1.0", "Accept": "text/event-stream"},
            {"message": init_msg},
        )
        tracker.consume(sse)
    else:
        reply = transport(
            "POST",
            iface.url + "/message:send",
            {"A2A-Version": "1.0"},
            {"message": init_msg, "configuration": {"returnImmediately": True}},
        )
        tracker.apply(reply, first=True)

    # Poll/recover up to pause or completion
    if not tracker.done and not tracker.paused:
        task_path = "/tasks/" + quote(tracker.task_id, safe="")
        for _ in range(max_attempts):
            tracker.snapshot(transport("GET", iface.url + task_path, {"A2A-Version": "1.0"}, None))
            if tracker.done or tracker.paused:
                break

    if tracker.paused:
        # Stateless client forgets to attach taskId/contextId when resuming!
        followup = {
            "messageId": "stateless-2",
            "role": "ROLE_USER",
            "parts": [{"text": _response_for_pause(tracker.state, ticket)}],
        }
        try:
            endpoint = "/message:stream" if iface.streaming else "/message:send"
            headers = {"A2A-Version": "1.0"}
            if iface.streaming:
                headers["Accept"] = "text/event-stream"
            transport("POST", iface.url + endpoint, headers, {"message": followup})
        except ValueError:
            return {
                "succeeded": False,
                "reason": "correlation_rejected_orphaned_resume",
                "requests": len(transport.calls),
            }

    expected_terminal = (
        None if ticket["fast_path_message"] else EXPECTED_TERMINAL_BY_DECISION[ticket["decision"]]
    )
    ok = tracker.done and (
        (ticket["fast_path_message"] and tracker.message is not None)
        or (not ticket["fast_path_message"] and tracker.state == expected_terminal)
    )
    return {"succeeded": ok, "reason": "ok" if ok else "incomplete", "requests": len(transport.calls)}


def _run_taskstream_ticket(ticket: dict[str, Any], max_attempts: int) -> dict[str, Any]:
    """Lean protocol-only execution helper used by symmetric benchmarks."""
    server = _ChangeControlServer(ticket)
    card = _card_for_ticket(ticket)
    transport = RoutedTransport(DEFAULT_ORIGIN, card, server.handle, expected_base=DEFAULT_BASE)
    client = Client(transport, DEFAULT_ORIGIN, attempts=max_attempts)
    task = client.send(ticket["change_summary"])
    guard_turns = 0
    while task.paused and guard_turns < 4:
        guard_turns += 1
        task = client.send(_response_for_pause(task.state, ticket))
    return {
        "succeeded": task.done,
        "state": "STANDALONE_MESSAGE" if ticket["fast_path_message"] else task.state,
        "requests": len(transport.calls),
    }


def execute_approval_batch(
    tickets: list[dict[str, Any]],
    *,
    max_attempts: int = 4,
    include_baseline: bool = True,
) -> dict[str, Any]:
    """Run a validated batch of change-control tickets through ``taskstream.Client``."""
    max_attempts = require_int(max_attempts, "max_attempts", minimum=1, maximum=100)
    include_baseline = require_bool(include_baseline, "include_baseline")
    tickets = _validate_tickets(tickets)
    records: list[dict[str, Any]] = []
    total_pauses = 0
    total_correlated_resumes = 0
    total_terminal_reopen_blocks = 0
    total_requests = 0
    streaming_count = 0
    polling_count = 0
    fast_path_count = 0
    baseline_successes = 0
    baseline_orphaned = 0

    for ticket in tickets:
        server = _ChangeControlServer(ticket)
        card = _card_for_ticket(ticket)
        transport = RoutedTransport(DEFAULT_ORIGIN, card, server.handle, expected_base=DEFAULT_BASE)
        client = Client(transport, DEFAULT_ORIGIN, attempts=max_attempts)

        if client.interface.streaming:
            streaming_count += 1
        else:
            polling_count += 1

        task = client.send(ticket["change_summary"])
        pauses_seen: list[str] = []
        guard_turns = 0
        while task.paused and guard_turns < 4:
            guard_turns += 1
            pauses_seen.append(task.state)
            reply_text = _response_for_pause(task.state, ticket)
            task = client.send(reply_text)

        # Verify every resume POST carried matching taskId and contextId.
        send_calls = [
            c for c in transport.calls if c["method"] == "POST" and c["url"].endswith((":stream", ":send"))
        ]
        resume_calls = send_calls[1:]
        correlation_intact = all(
            c["body"]["message"].get("taskId") == task.task_id
            and c["body"]["message"].get("contextId") == task.context_id
            for c in resume_calls
        )

        # Verify terminal lock prevents reopening finished tasks without issuing any network call.
        reopen_blocked = False
        calls_before_reopen = len(transport.calls)
        try:
            client.send("attempt-reopen-after-terminal")
        except ValueError as exc:
            if (
                len(transport.calls) == calls_before_reopen
                and "Start a new client for an unrelated request" in str(exc)
            ):
                reopen_blocked = True

        if reopen_blocked:
            total_terminal_reopen_blocks += 1

        if ticket["fast_path_message"]:
            fast_path_count += 1
            expected_ok = task.done and task.message is not None and task.task_id is None
            final_state = "STANDALONE_MESSAGE"
        else:
            expected_terminal = EXPECTED_TERMINAL_BY_DECISION[ticket["decision"]]
            expected_ok = task.done and task.state == expected_terminal and correlation_intact
            final_state = task.state

        total_pauses += len(pauses_seen)
        total_correlated_resumes += server.correlated_resumes
        total_requests += len(transport.calls)

        if include_baseline:
            base = _stateless_baseline_ticket(ticket, max_attempts)
            if base["succeeded"]:
                baseline_successes += 1
            if base["reason"] == "correlation_rejected_orphaned_resume":
                baseline_orphaned += 1

        records.append(
            {
                "ticket_id": ticket["ticket_id"],
                "service": ticket["service"],
                "transport": "streaming" if client.interface.streaming else "polling",
                "pauses_handled": pauses_seen,
                "correlated_resumes": server.correlated_resumes,
                "correlation_intact": correlation_intact,
                "terminal_reopen_blocked": reopen_blocked,
                "final_state": final_state,
                "artifact_ids": sorted(task.artifacts),
                "message_received": deepcopy(task.message) if task.message is not None else None,
                "http_requests": len(transport.calls),
                "passed": expected_ok and reopen_blocked,
            }
        )

    ticket_count = len(tickets)
    passed_count = sum(1 for r in records if r["passed"])
    ts_rate = round(passed_count / ticket_count, 4)
    base_rate = round(baseline_successes / ticket_count, 4) if include_baseline else 0.0

    metrics = {
        "tickets_total": ticket_count,
        "tickets_passed": passed_count,
        "taskstream_completion_rate": ts_rate,
        "stateless_baseline_completion_rate": base_rate,
        "stateless_baseline_orphaned_resumes": baseline_orphaned,
        "pause_transitions_handled": total_pauses,
        "correlated_resumes_verified": total_correlated_resumes,
        "terminal_reopen_blocks": total_terminal_reopen_blocks,
        "streaming_tickets": streaming_count,
        "polling_tickets": polling_count,
        "fast_path_messages": fast_path_count,
        "total_http_requests": total_requests,
        "workflow_digest": canonical_digest(records),
    }

    return {
        "slug": SLUG,
        "title": TITLE,
        "summary": SUMMARY,
        "metrics": metrics,
        "result": {
            "tickets": records,
        },
    }


def run_use_case(
    *,
    tickets: list[dict[str, Any]] | None = None,
    ticket_count: int = 5,
    max_attempts: int = 4,
    seed: int = 42,
) -> dict[str, Any]:
    """Run the multi-turn change approval workflow end-to-end."""
    max_attempts = require_int(max_attempts, "max_attempts", minimum=1, maximum=100)
    if tickets is None:
        raw_tickets = build_approval_tickets(count=ticket_count, seed=seed)
    else:
        raw_tickets = tickets
    validated = _validate_tickets(raw_tickets)
    return execute_approval_batch(validated, max_attempts=max_attempts, include_baseline=True)
