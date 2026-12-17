"""Offline performance, memory, scaling, and baseline benchmarks for A2A use cases.

Measures end-to-end offline client and in-process mock-transport execution (separating
workload/plan generation outside the timed loops) via ``time.perf_counter()`` and peak
allocated memory via ``tracemalloc`` in a dedicated post-timing pass so tracer overhead
does not skew latency percentiles.
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
import time
import tracemalloc
from typing import Any, Callable

from taskstream.client import Client
from use_cases import (
    federated_gateway_dispatch as uc3,
    multi_artifact_stream_recovery as uc1,
    paused_approval_workflow as uc2,
)
from use_cases._transport import RoutedTransport, require_int


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        raise ValueError("Cannot compute percentile of an empty sample")
    if len(sorted_values) == 1:
        return sorted_values[0]
    pos = (pct / 100.0) * (len(sorted_values) - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return sorted_values[lo]
    frac = pos - lo
    return sorted_values[lo] + frac * (sorted_values[hi] - sorted_values[lo])


def _measure_callable(fn: Callable[[], Any], runs: int) -> dict[str, Any]:
    """Run two warmup calls, *runs* timed calls, and a dedicated tracemalloc pass."""
    fn()
    fn()
    samples_ms: list[float] = []
    last_output: Any = None
    for _ in range(runs):
        t0 = time.perf_counter()
        last_output = fn()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        samples_ms.append(elapsed_ms)

    sorted_ms = sorted(samples_ms)
    mean_ms = statistics.fmean(sorted_ms)
    p50_ms = _percentile(sorted_ms, 50.0)
    p95_ms = _percentile(sorted_ms, 95.0)
    ops_per_sec = 1000.0 / mean_ms if mean_ms > 0 else 0.0

    # Measure peak memory in a separate pass to keep tracemalloc out of latency timings.
    was_tracing = tracemalloc.is_tracing()
    if was_tracing:
        tracemalloc.stop()
    tracemalloc.start()
    try:
        fn()
        _, peak_bytes = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
        if was_tracing:
            tracemalloc.start()

    return {
        "mean_ms": round(mean_ms, 4),
        "p50_ms": round(p50_ms, 4),
        "p95_ms": round(p95_ms, 4),
        "ops_per_sec": round(ops_per_sec, 2),
        "peak_memory_kb": round(peak_bytes / 1024.0, 2),
        "last_output": last_output,
    }


def _drop_schedule_for_plan(event_count: int, drop_count: int) -> tuple[int, ...]:
    step = max(2, (event_count - 2) // (drop_count + 1))
    drops = [min(event_count - 2, step * (i + 1)) for i in range(drop_count)]
    return tuple(sorted(set(d for d in drops if 1 <= d <= event_count - 2)))


def _bench_multi_artifact_recovery(runs: int, seed: int) -> dict[str, Any]:
    # Pre-build deterministic workload plans outside the timed loops.
    primary_plan = uc1.build_incident_stream_plan(
        incident_id="inc-bench", chunks_per_artifact=24, seed=seed
    )
    primary_drops = _drop_schedule_for_plan(len(primary_plan["events"]), drop_count=5)
    primary_attempts = len(primary_drops) + 3
    card = uc1._build_card()
    prompt = f"Generate incident postmortem for {primary_plan['incident_id']}"

    def run_taskstream() -> Any:
        server = uc1._FlakyIncidentServer(
            primary_plan, primary_drops, drop_first_subscribe_immediately=True
        )
        transport = RoutedTransport(
            uc1.DEFAULT_ORIGIN, card, server.handle, expected_base=uc1.DEFAULT_BASE
        )
        return Client(transport, uc1.DEFAULT_ORIGIN, attempts=primary_attempts).send(prompt)

    def run_naive() -> dict[str, Any]:
        server = uc1._FlakyIncidentServer(
            primary_plan, primary_drops, drop_first_subscribe_immediately=True
        )
        transport = RoutedTransport(
            uc1.DEFAULT_ORIGIN, card, server.handle, expected_base=uc1.DEFAULT_BASE
        )
        return uc1.naive_append_recovery(
            transport, uc1.DEFAULT_ORIGIN, prompt, attempts=primary_attempts
        )

    ts_perf = _measure_callable(run_taskstream, runs)
    base_perf = _measure_callable(run_naive, runs)

    # Full deterministic quality metrics from paired execution.
    paired = uc1.execute_recovery_from_plan(
        primary_plan,
        drop_indices=primary_drops,
        max_attempts=primary_attempts,
        drop_first_subscribe_immediately=True,
        include_baseline=True,
    )

    # Multi-scale timing profile (small / medium / large).
    scale_runs = max(3, min(8, runs))
    scale_timings: list[dict[str, Any]] = []
    for label, chunks, drop_n in (("small", 8, 3), ("medium", 24, 5), ("large", 64, 9)):
        plan = uc1.build_incident_stream_plan(
            incident_id=f"inc-{label}", chunks_per_artifact=chunks, seed=seed
        )
        drops = _drop_schedule_for_plan(len(plan["events"]), drop_count=drop_n)
        attempts = len(drops) + 3
        scale_prompt = f"Generate incident postmortem for {plan['incident_id']}"

        def _run_scale(p: dict[str, Any] = plan, d: tuple[int, ...] = drops, a: int = attempts, pr: str = scale_prompt) -> Any:
            srv = uc1._FlakyIncidentServer(p, d, drop_first_subscribe_immediately=True)
            tr = RoutedTransport(uc1.DEFAULT_ORIGIN, card, srv.handle, expected_base=uc1.DEFAULT_BASE)
            return Client(tr, uc1.DEFAULT_ORIGIN, attempts=a).send(pr)

        s_perf = _measure_callable(_run_scale, scale_runs)
        scale_timings.append(
            {
                "scale": label,
                "chunks_per_artifact": chunks,
                "ground_truth_parts": chunks * 3,
                "scheduled_drops": len(drops),
                "total_drops": len(drops) + 1,
                "mean_ms": s_perf["mean_ms"],
                "p95_ms": s_perf["p95_ms"],
                "peak_memory_kb": s_perf["peak_memory_kb"],
            }
        )

    return {
        "slug": uc1.SLUG,
        "runs": runs,
        "workload": "3 artifacts x 24 chunks (72 parts), 5 scheduled drops + 1 immediate subscribe drop",
        "mean_ms": ts_perf["mean_ms"],
        "p50_ms": ts_perf["p50_ms"],
        "p95_ms": ts_perf["p95_ms"],
        "ops_per_sec": ts_perf["ops_per_sec"],
        "peak_memory_kb": ts_perf["peak_memory_kb"],
        "baseline_name": "naive_append_recovery",
        "baseline_mean_ms": base_perf["mean_ms"],
        "baseline_p50_ms": base_perf["p50_ms"],
        "baseline_p95_ms": base_perf["p95_ms"],
        "baseline_peak_memory_kb": base_perf["peak_memory_kb"],
        "scale_timings": scale_timings,
        "quality_metrics": paired["metrics"],
    }


def _bench_paused_approval_workflow(runs: int, seed: int) -> dict[str, Any]:
    tickets = uc2.build_approval_tickets(count=20, seed=seed)

    def run_taskstream() -> list[dict[str, Any]]:
        return [uc2._run_taskstream_ticket(t, max_attempts=4) for t in tickets]

    def run_baseline() -> list[dict[str, Any]]:
        return [uc2._stateless_baseline_ticket(t, max_attempts=4) for t in tickets]

    ts_perf = _measure_callable(run_taskstream, runs)
    base_perf = _measure_callable(run_baseline, runs)
    paired = uc2.execute_approval_batch(tickets, max_attempts=4, include_baseline=True)

    scale_runs = max(3, min(8, runs))
    scale_timings: list[dict[str, Any]] = []
    for label, count in (("small", 5), ("medium", 20), ("large", 50)):
        batch = uc2.build_approval_tickets(count=count, seed=seed)
        s_perf = _measure_callable(
            lambda b=batch: [uc2._run_taskstream_ticket(t, max_attempts=4) for t in b],
            scale_runs,
        )
        scale_timings.append(
            {
                "scale": label,
                "tickets": count,
                "mean_ms": s_perf["mean_ms"],
                "p95_ms": s_perf["p95_ms"],
                "peak_memory_kb": s_perf["peak_memory_kb"],
            }
        )

    return {
        "slug": uc2.SLUG,
        "runs": runs,
        "workload": "20 multi-turn approval tickets (streaming+drop, polling, reject, cancel, fast-path)",
        "mean_ms": ts_perf["mean_ms"],
        "p50_ms": ts_perf["p50_ms"],
        "p95_ms": ts_perf["p95_ms"],
        "ops_per_sec": ts_perf["ops_per_sec"],
        "peak_memory_kb": ts_perf["peak_memory_kb"],
        "baseline_name": "stateless_client_baseline",
        "baseline_mean_ms": base_perf["mean_ms"],
        "baseline_p50_ms": base_perf["p50_ms"],
        "baseline_p95_ms": base_perf["p95_ms"],
        "baseline_peak_memory_kb": base_perf["peak_memory_kb"],
        "scale_timings": scale_timings,
        "quality_metrics": paired["metrics"],
    }


def _bench_federated_gateway_dispatch(runs: int, seed: int) -> dict[str, Any]:
    jobs = uc3.build_gateway_jobs(count=27, seed=seed)

    def run_taskstream() -> list[dict[str, Any]]:
        return [uc3._run_taskstream_job(j, sla_attempts=2) for j in jobs]

    def run_baseline() -> list[dict[str, Any]]:
        return [uc3._run_permissive_baseline_job(j, sla_attempts=2) for j in jobs]

    ts_perf = _measure_callable(run_taskstream, runs)
    base_perf = _measure_callable(run_baseline, runs)
    paired = uc3.execute_gateway_batch(jobs, sla_attempts=2, include_baseline=True)

    scale_runs = max(3, min(8, runs))
    scale_timings: list[dict[str, Any]] = []
    for label, count in (("small", 9), ("medium", 27), ("large", 54)):
        batch = uc3.build_gateway_jobs(count=count, seed=seed)
        s_perf = _measure_callable(
            lambda b=batch: [uc3._run_taskstream_job(j, sla_attempts=2) for j in b],
            scale_runs,
        )
        scale_timings.append(
            {
                "scale": label,
                "jobs": count,
                "mean_ms": s_perf["mean_ms"],
                "p95_ms": s_perf["p95_ms"],
                "peak_memory_kb": s_perf["peak_memory_kb"],
            }
        )

    return {
        "slug": uc3.SLUG,
        "runs": runs,
        "workload": "27 heterogeneous tenant gateway jobs across 9 discovery, SLA, and isolation profiles",
        "mean_ms": ts_perf["mean_ms"],
        "p50_ms": ts_perf["p50_ms"],
        "p95_ms": ts_perf["p95_ms"],
        "ops_per_sec": ts_perf["ops_per_sec"],
        "peak_memory_kb": ts_perf["peak_memory_kb"],
        "baseline_name": "permissive_gateway_baseline",
        "baseline_mean_ms": base_perf["mean_ms"],
        "baseline_p50_ms": base_perf["p50_ms"],
        "baseline_p95_ms": base_perf["p95_ms"],
        "baseline_peak_memory_kb": base_perf["peak_memory_kb"],
        "scale_timings": scale_timings,
        "quality_metrics": paired["metrics"],
    }


def run_benchmarks(*, runs: int = 20, seed: int = 42) -> dict[str, Any]:
    """Execute all offline use-case benchmarks and return structured metrics."""
    runs = require_int(runs, "runs", minimum=1, maximum=1000)
    seed = require_int(seed, "seed")
    return {
        "seed": seed,
        "runs": runs,
        "benchmarks": [
            _bench_multi_artifact_recovery(runs=runs, seed=seed),
            _bench_paused_approval_workflow(runs=runs, seed=seed),
            _bench_federated_gateway_dispatch(runs=runs, seed=seed),
        ],
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m benchmarks.bench_use_cases",
        description="Run offline latency, memory, scaling, and quality benchmarks for A2A use cases.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Emit structured JSON output.",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=20,
        help="Measured iterations per benchmark (default: 20, range: 1..1000).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Deterministic random seed (default: 42).",
    )
    args = parser.parse_args(argv)
    if not (1 <= args.runs <= 1000):
        parser.error("--runs must be between 1 and 1000")
    return args


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    payload = run_benchmarks(runs=args.runs, seed=args.seed)
    if args.as_json:
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0

    header = (
        f"{'Use Case':32} {'Mean ms':>9} {'P50 ms':>9} {'P95 ms':>9} "
        f"{'Ops/s':>9} {'Peak KB':>9} {'Base ms':>9}"
    )
    print(header)
    print("-" * len(header))
    for entry in payload["benchmarks"]:
        print(
            f"{entry['slug']:32} "
            f"{entry['mean_ms']:9.3f} "
            f"{entry['p50_ms']:9.3f} "
            f"{entry['p95_ms']:9.3f} "
            f"{entry['ops_per_sec']:9.1f} "
            f"{entry['peak_memory_kb']:9.1f} "
            f"{entry['baseline_mean_ms']:9.3f}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
