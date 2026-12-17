"""Comprehensive unit, invariant, determinism, and benchmark tests for practical use cases."""
from __future__ import annotations

from copy import deepcopy
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import unittest

from benchmarks import bench_use_cases
from use_cases import (
    USE_CASES_BY_SLUG,
    federated_gateway_dispatch as uc3,
    multi_artifact_stream_recovery as uc1,
    paused_approval_workflow as uc2,
    run_all,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


def _offline_env(*, hash_seed: str | None = None) -> dict[str, str]:
    env = dict(os.environ)
    for key in (
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "GEMINI_API_KEY",
        "GOOGLE_API_KEY",
        "AZURE_OPENAI_API_KEY",
        "OPENROUTER_API_KEY",
        "HF_TOKEN",
        "HUGGING_FACE_HUB_TOKEN",
    ):
        env.pop(key, None)
    env["PYTHONUTF8"] = "1"
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    if hash_seed is not None:
        env["PYTHONHASHSEED"] = hash_seed
    return env


class TestMultiArtifactStreamRecovery(unittest.TestCase):
    def test_end_to_end_recovery_matches_ground_truth_and_eliminates_duplication(self):
        out = uc1.run_use_case(incident_id="inc-4821", chunks_per_artifact=8, seed=42)
        metrics = out["metrics"]
        result = out["result"]

        self.assertEqual(out["slug"], uc1.SLUG)
        self.assertEqual(result["final_state"], "TASK_STATE_COMPLETED")
        self.assertEqual(metrics["artifact_count"], 3)
        self.assertEqual(metrics["total_ground_truth_parts"], 24)
        self.assertEqual(metrics["revisions_applied"], 1)
        self.assertEqual(metrics["artifacts_closed_before_completion"], 3)
        self.assertEqual(metrics["stream_drops_simulated"], 4)
        self.assertEqual(metrics["truncated_frames_discarded"], 4)
        self.assertTrue(metrics["taskstream_exact_match"])
        self.assertEqual(metrics["taskstream_duplicate_parts"], 0)
        self.assertEqual(metrics["taskstream_sha256"], metrics["ground_truth_sha256"])

        # Verify append=False draft replacement eliminated the draft hypothesis cleanly.
        root_cause_parts = result["reconstructed_artifacts"]["root_cause"]
        self.assertEqual(len(root_cause_parts), 8)
        self.assertIn("CONFIRMED root cause", root_cause_parts[0]["text"])
        self.assertTrue(all("DRAFT hypothesis" not in p["text"] for p in root_cause_parts))

        # Verify structured data parts in remediation were preserved intact.
        remediation_parts = result["reconstructed_artifacts"]["remediation"]
        self.assertEqual(len(remediation_parts), 8)
        self.assertEqual(remediation_parts[0]["data"]["step"], 1)
        self.assertEqual(remediation_parts[0]["data"]["priority"], "P0")
        self.assertEqual(remediation_parts[-1]["data"]["step"], 8)

        # Verify lastChunk closed the final artifact on the client Tracker.
        self.assertIn("remediation", result["closed_artifacts"])
        self.assertTrue(result["artifact_summaries"]["remediation"]["closed"])
        for aid in ("timeline", "root_cause", "remediation"):
            self.assertTrue(result["artifact_summaries"][aid]["matches_ground_truth"])
            self.assertEqual(result["artifact_summaries"][aid]["part_count"], 8)

        # Verify fair naive append baseline exhibits chunk duplication on identical drops.
        self.assertEqual(metrics["taskstream_http_requests"], metrics["naive_http_requests"])
        self.assertFalse(metrics["naive_exact_match"])
        self.assertGreater(metrics["naive_duplicate_parts"], 0)
        self.assertGreater(metrics["naive_extra_chars"], 0)
        self.assertNotEqual(metrics["naive_sha256"], metrics["ground_truth_sha256"])
        self.assertEqual(metrics["duplication_reduction_pct"], 100.0)

    def test_clean_stream_no_drops_closes_all_artifacts_and_agrees_with_naive(self):
        out = uc1.run_use_case(
            incident_id="inc-clean",
            chunks_per_artifact=4,
            drop_indices=(),
            drop_first_subscribe_immediately=False,
            seed=7,
        )
        metrics = out["metrics"]
        result = out["result"]

        self.assertEqual(metrics["stream_drops_simulated"], 0)
        self.assertEqual(metrics["truncated_frames_discarded"], 0)
        self.assertEqual(metrics["taskstream_http_requests"], 2)
        self.assertEqual(metrics["naive_http_requests"], 2)
        self.assertTrue(metrics["taskstream_exact_match"])
        self.assertTrue(metrics["naive_exact_match"])
        self.assertEqual(metrics["taskstream_duplicate_parts"], 0)
        self.assertEqual(metrics["naive_duplicate_parts"], 0)
        self.assertEqual(metrics["duplication_reduction_pct"], 0.0)
        self.assertEqual(result["closed_artifacts"], ["remediation", "root_cause", "timeline"])

    def test_insufficient_attempts_raises_timeout(self):
        with self.assertRaises(TimeoutError):
            uc1.run_use_case(
                incident_id="inc-timeout",
                chunks_per_artifact=6,
                drop_indices=(2, 7, 13),
                max_attempts=1,
                drop_first_subscribe_immediately=False,
                seed=11,
            )

    def test_invalid_inputs_rejected(self):
        invalid_kwargs = [
            {"incident_id": ""},
            {"incident_id": "   "},
            {"incident_id": 123},
            {"chunks_per_artifact": 1},
            {"chunks_per_artifact": 0},
            {"chunks_per_artifact": True},
            {"max_attempts": 0},
            {"max_attempts": -2},
            {"max_attempts": False},
            {"drop_indices": [-1]},
            {"drop_indices": [0]},
            {"drop_indices": [2, 2]},
            {"drop_indices": [999]},
            {"drop_indices": "12"},
            {"drop_indices": [True]},
            {"drop_first_subscribe_immediately": 1},
            {"seed": True},
        ]
        for kwargs in invalid_kwargs:
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValueError):
                    uc1.run_use_case(**kwargs)

    def test_determinism_and_no_output_aliasing(self):
        first = uc1.run_use_case(incident_id="inc-det", chunks_per_artifact=5, seed=99)
        baseline_copy = deepcopy(first)
        # Mutate returned structures aggressively.
        first["metrics"]["taskstream_duplicate_parts"] = 999
        first["result"]["reconstructed_artifacts"]["timeline"].append({"text": "mutated"})
        first["result"]["reconstructed_artifacts"]["remediation"][0]["data"]["priority"] = "CORRUPT"

        second = uc1.run_use_case(incident_id="inc-det", chunks_per_artifact=5, seed=99)
        self.assertEqual(second, baseline_copy)

    def test_percent_encoded_ids_generator_drops_rollover_and_direct_guards(self):
        for special_id in ("inc:4821", "inc/4821", "inc 4821", "inc+1#2?3@4", "inc-café"):
            with self.subTest(incident_id=special_id):
                out = uc1.run_use_case(
                    incident_id=special_id,
                    chunks_per_artifact=4,
                    drop_indices=(i for i in (2, 7)),
                    max_attempts=5,
                    seed=13,
                )
                self.assertEqual(out["result"]["final_state"], "TASK_STATE_COMPLETED")
                self.assertTrue(out["metrics"]["taskstream_exact_match"])
                self.assertEqual(out["metrics"]["taskstream_duplicate_parts"], 0)
                self.assertGreater(out["metrics"]["naive_duplicate_parts"], 0)

        # Verify timeline timestamp rolls over hours cleanly past 60 minutes.
        plan = uc1.build_incident_stream_plan(incident_id="inc-long", chunks_per_artifact=40, seed=1)
        for part in plan["ground_truth"]["timeline"]:
            hh_mm = part["text"][1:6]
            hh, mm = map(int, hh_mm.split(":"))
            self.assertTrue(0 <= hh < 24 and 0 <= mm < 60, f"Invalid timestamp {hh_mm}")

        with self.assertRaises(ValueError):
            uc1.execute_recovery_from_plan(plan, drop_indices=(2,), max_attempts=True)

        # Direct execute_recovery_from_plan must materialize generator drop_indices for both runs
        # and reject invalid drop_indices or malformed plans with ValueError.
        small_plan = uc1.build_incident_stream_plan(incident_id="inc-gen", chunks_per_artifact=6, seed=42)
        gen_out = uc1.execute_recovery_from_plan(
            small_plan,
            drop_indices=(i for i in (3, 9, 15)),
            max_attempts=6,
            drop_first_subscribe_immediately=False,
            include_baseline=True,
        )
        gm = gen_out["metrics"]
        self.assertEqual(gm["stream_drops_simulated"], 3)
        self.assertEqual(gm["taskstream_http_requests"], 8)
        self.assertEqual(gm["naive_http_requests"], 8)
        self.assertTrue(gm["taskstream_exact_match"])
        self.assertFalse(gm["naive_exact_match"])
        self.assertGreater(gm["naive_duplicate_parts"], 0)
        self.assertEqual(gm["duplication_reduction_pct"], 100.0)

        for bad_drops in (None, [True], [-1], [999], [3, 3], "39"):
            with self.subTest(bad_drops=bad_drops):
                with self.assertRaises(ValueError):
                    uc1.execute_recovery_from_plan(small_plan, drop_indices=bad_drops)
        for bad_plan in ({}, "bad", {"incident_id": "x", "task_id": "t", "context_id": "c", "events": []}):
            with self.subTest(bad_plan=bad_plan):
                with self.assertRaises(ValueError):
                    uc1.execute_recovery_from_plan(bad_plan, drop_indices=())


class TestPausedApprovalWorkflow(unittest.TestCase):
    def test_end_to_end_mixed_transport_approval_batch(self):
        out = uc2.run_use_case(ticket_count=5, max_attempts=4, seed=42)
        metrics = out["metrics"]
        records = {r["ticket_id"]: r for r in out["result"]["tickets"]}

        self.assertEqual(out["slug"], uc2.SLUG)
        self.assertEqual(metrics["tickets_total"], 5)
        self.assertEqual(metrics["tickets_passed"], 5)
        self.assertEqual(metrics["taskstream_completion_rate"], 1.0)
        self.assertEqual(metrics["stateless_baseline_completion_rate"], 0.2)
        self.assertEqual(metrics["stateless_baseline_orphaned_resumes"], 4)
        self.assertEqual(metrics["pause_transitions_handled"], 7)
        self.assertEqual(metrics["correlated_resumes_verified"], 7)
        self.assertEqual(metrics["terminal_reopen_blocks"], 5)
        self.assertEqual(metrics["streaming_tickets"], 4)
        self.assertEqual(metrics["polling_tickets"], 1)
        self.assertEqual(metrics["fast_path_messages"], 1)

        # Ticket 1: streaming with mid-stream drop before AUTH_REQUIRED, then INPUT_REQUIRED -> COMPLETED
        t1 = records["chg-101"]
        self.assertEqual(t1["transport"], "streaming")
        self.assertEqual(t1["pauses_handled"], ["TASK_STATE_AUTH_REQUIRED", "TASK_STATE_INPUT_REQUIRED"])
        self.assertEqual(t1["correlated_resumes"], 2)
        self.assertTrue(t1["correlation_intact"])
        self.assertTrue(t1["terminal_reopen_blocked"])
        self.assertEqual(t1["final_state"], "TASK_STATE_COMPLETED")
        self.assertEqual(t1["artifact_ids"], ["audit_receipt", "change_plan", "preflight_report"])
        # Includes extra GET recovery call after mid-stream drop before AUTH_REQUIRED.
        self.assertEqual(t1["http_requests"], 5)

        # Ticket 2: polling-only fallback through both AUTH_REQUIRED and INPUT_REQUIRED -> COMPLETED
        t2 = records["chg-102"]
        self.assertEqual(t2["transport"], "polling")
        self.assertEqual(t2["pauses_handled"], ["TASK_STATE_AUTH_REQUIRED", "TASK_STATE_INPUT_REQUIRED"])
        self.assertEqual(t2["correlated_resumes"], 2)
        self.assertTrue(t2["correlation_intact"])
        self.assertEqual(t2["final_state"], "TASK_STATE_COMPLETED")
        self.assertEqual(t2["http_requests"], 10)  # 1 card + 3 sends + 6 GetTask polls

        # Ticket 3: operator rejection -> REJECTED
        self.assertEqual(records["chg-103"]["final_state"], "TASK_STATE_REJECTED")
        self.assertEqual(records["chg-103"]["correlated_resumes"], 2)

        # Ticket 4: canceled at AUTH_REQUIRED -> CANCELED
        self.assertEqual(records["chg-104"]["final_state"], "TASK_STATE_CANCELED")
        self.assertEqual(records["chg-104"]["pauses_handled"], ["TASK_STATE_AUTH_REQUIRED"])
        self.assertEqual(records["chg-104"]["correlated_resumes"], 1)

        # Ticket 5: fast-path standalone message -> no task created
        t5 = records["chg-105"]
        self.assertEqual(t5["final_state"], "STANDALONE_MESSAGE")
        self.assertEqual(t5["pauses_handled"], [])
        self.assertEqual(t5["artifact_ids"], [])
        self.assertIsNotNone(t5["message_received"])
        self.assertEqual(t5["http_requests"], 2)

    def test_custom_failed_decision_and_polling_timeout_bound(self):
        custom = [
            {
                "ticket_id": "chg-fail-1",
                "service": "settlement-engine",
                "change_summary": "Run guarded migration",
                "streaming": False,
                "require_auth": True,
                "require_input": True,
                "poll_steps": 2,
                "decision": "fail",
            }
        ]
        out = uc2.run_use_case(tickets=custom, max_attempts=3)
        self.assertEqual(out["metrics"]["tickets_passed"], 1)
        self.assertEqual(out["result"]["tickets"][0]["final_state"], "TASK_STATE_FAILED")

        # Insufficient attempts for poll_steps=5 must raise TimeoutError.
        slow_poll = [{**custom[0], "ticket_id": "chg-slow-1", "poll_steps": 5}]
        with self.assertRaises(TimeoutError):
            uc2.run_use_case(tickets=slow_poll, max_attempts=2)

    def test_defensive_copying_of_inputs_and_outputs(self):
        custom = uc2.build_approval_tickets(count=3, seed=19)
        custom_before = deepcopy(custom)
        first = uc2.run_use_case(tickets=custom, max_attempts=4)
        self.assertEqual(custom, custom_before)

        snapshot_first = deepcopy(first)
        first["result"]["tickets"][0]["pauses_handled"].append("CORRUPTED")
        second = uc2.run_use_case(tickets=custom, max_attempts=4)
        self.assertEqual(second, snapshot_first)

    def test_invalid_inputs_rejected(self):
        invalid_cases = [
            {"tickets": []},
            {"tickets": "not-a-list"},
            {"tickets": [{"ticket_id": "a", "service": "svc"}, {"ticket_id": "a", "service": "svc"}]},
            {"tickets": [{"ticket_id": "", "service": "svc"}]},
            {"tickets": [{"ticket_id": "a", "service": "svc", "decision": "invalid"}]},
            {"tickets": [{"ticket_id": "a", "service": "svc", "streaming": 1}]},
            {"tickets": [{"ticket_id": "a", "service": "svc", "poll_steps": -1}]},
            {"ticket_count": 0},
            {"ticket_count": True},
            {"max_attempts": 0},
            {"max_attempts": False},
            {"seed": True},
        ]
        for kwargs in invalid_cases:
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValueError):
                    uc2.run_use_case(**kwargs)

    def test_percent_encoded_ids_generators_and_direct_guards(self):
        special_tickets = [
            {
                "ticket_id": "chg:101",
                "service": "db/primary",
                "streaming": False,
                "poll_steps": 1,
                "decision": "approve",
            },
            {
                "ticket_id": "chg/102 café",
                "service": "edge proxy",
                "streaming": True,
                "drop_before_auth": True,
                "decision": "cancel",
                "require_input": False,
            },
        ]
        # Pass via generator expression to confirm iterator support.
        out = uc2.run_use_case(tickets=(t for t in special_tickets), max_attempts=4)
        self.assertEqual(out["metrics"]["tickets_passed"], 2)
        self.assertEqual(out["metrics"]["terminal_reopen_blocks"], 2)
        states = {r["ticket_id"]: r["final_state"] for r in out["result"]["tickets"]}
        self.assertEqual(states["chg:101"], "TASK_STATE_COMPLETED")
        self.assertEqual(states["chg/102 café"], "TASK_STATE_CANCELED")

        with self.assertRaises(ValueError):
            uc2.execute_approval_batch([])
        with self.assertRaises(ValueError):
            uc2.execute_approval_batch(special_tickets, max_attempts=True)


class TestFederatedGatewayDispatch(unittest.TestCase):
    def test_end_to_end_gateway_discovery_sla_and_isolation(self):
        out = uc3.run_use_case(job_count=9, sla_attempts=2, seed=42)
        metrics = out["metrics"]
        by_profile = {row["profile"]: row for row in out["result"]["ledger"]}

        self.assertEqual(out["slug"], uc3.SLUG)
        self.assertEqual(metrics["jobs_total"], 9)
        self.assertEqual(metrics["completed_jobs"], 3)
        self.assertEqual(metrics["timed_out_within_sla"], 1)
        self.assertEqual(metrics["incompatible_cards_rejected"], 1)
        self.assertEqual(metrics["protocol_violations_blocked"], 4)
        self.assertEqual(metrics["interface_selection_accuracy_taskstream"], 1.0)
        self.assertEqual(metrics["tenant_isolation_breaches_taskstream"], 0)

        # Verify individual profile behavior
        self.assertEqual(by_profile["clean_stream"]["status"], "completed")
        self.assertTrue(by_profile["clean_stream"]["selected_url"].endswith("/a2a/primary"))
        self.assertEqual(by_profile["clean_stream"]["http_requests"], 2)
        self.assertIn("chunk-2 verified.", by_profile["clean_stream"]["output_text"])

        self.assertEqual(by_profile["flaky_stream"]["status"], "completed")
        self.assertTrue(by_profile["flaky_stream"]["selected_url"].endswith("/a2a/primary"))
        self.assertEqual(by_profile["flaky_stream"]["http_requests"], 4)
        self.assertEqual(by_profile["flaky_stream"]["output_text"].count("chunk-1"), 1)

        self.assertEqual(by_profile["polling_fallback"]["status"], "completed")
        self.assertFalse(by_profile["polling_fallback"]["streaming"])
        self.assertEqual(by_profile["polling_fallback"]["http_requests"], 4)

        self.assertEqual(by_profile["stalled_sla"]["status"], "timed_out_within_sla")
        self.assertEqual(by_profile["stalled_sla"]["http_requests"], 4)

        self.assertEqual(by_profile["incompatible_card"]["status"], "incompatible_interface_rejected")
        self.assertIsNone(by_profile["incompatible_card"]["selected_url"])
        self.assertEqual(by_profile["incompatible_card"]["http_requests"], 1)

        for profile, expected_err in (
            ("cross_task_spoof", "Unrelated task or context"),
            ("cross_context_spoof", "Unrelated task or context"),
            ("closed_artifact_append", "Cannot append without an open artifact"),
            ("post_terminal_tamper", "Expected exactly one event on an open task"),
        ):
            row = by_profile[profile]
            self.assertEqual(row["status"], "protocol_violation_blocked")
            self.assertIn(expected_err, row["error_detail"])
            self.assertEqual(row["output_text"], "")

        # Verify permissive baseline differentiation
        self.assertAlmostEqual(metrics["interface_selection_accuracy_baseline"], round(3 / 9, 4))
        self.assertEqual(metrics["tenant_isolation_breaches_baseline"], 2)
        self.assertEqual(metrics["protocol_violations_leaked_baseline"], 4)
        self.assertEqual(metrics["stalled_requests_taskstream"], 4)
        self.assertEqual(metrics["stalled_requests_baseline"], 10)
        self.assertLess(metrics["total_http_requests_taskstream"], metrics["total_http_requests_baseline"])

    def test_sla_attempts_directly_bounds_stalled_request_count(self):
        job = [{"job_id": "job-stall", "tenant": "acme", "profile": "stalled_sla", "payload": "Run"}]
        out1 = uc3.run_use_case(jobs=job, sla_attempts=1)
        out4 = uc3.run_use_case(jobs=job, sla_attempts=4)
        self.assertEqual(out1["result"]["ledger"][0]["http_requests"], 3)  # card + send + 1 poll
        self.assertEqual(out4["result"]["ledger"][0]["http_requests"], 6)  # card + send + 4 polls
        self.assertEqual(out1["metrics"]["timed_out_within_sla"], 1)
        self.assertEqual(out4["metrics"]["timed_out_within_sla"], 1)

    def test_invalid_inputs_and_defensive_copying(self):
        jobs = uc3.build_gateway_jobs(count=4, seed=5)
        before = deepcopy(jobs)
        first = uc3.run_use_case(jobs=jobs, sla_attempts=2)
        self.assertEqual(jobs, before)
        snap = deepcopy(first)
        first["result"]["ledger"][0]["status"] = "MUTATED"
        second = uc3.run_use_case(jobs=jobs, sla_attempts=2)
        self.assertEqual(second, snap)

        invalid_cases = [
            {"jobs": []},
            {"jobs": "bad"},
            {"jobs": [{"job_id": "j1", "tenant": "t1", "profile": "clean_stream"},
                      {"job_id": "j1", "tenant": "t2", "profile": "clean_stream"}]},
            {"jobs": [{"job_id": "j1", "tenant": "t1", "profile": "unknown_profile"}]},
            {"jobs": [{"job_id": "", "tenant": "t1", "profile": "clean_stream"}]},
            {"sla_attempts": 0},
            {"sla_attempts": True},
            {"job_count": 0},
            {"seed": False},
        ]
        for kwargs in invalid_cases:
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValueError):
                    uc3.run_use_case(**kwargs)

    def test_percent_encoded_ids_generators_and_direct_guards(self):
        special_jobs = [
            {"job_id": "job:01", "tenant": "acme/fin", "profile": "flaky_stream", "payload": "Run 1"},
            {"job_id": "job/02 café", "tenant": "north wind", "profile": "polling_fallback", "payload": "Run 2"},
            {"job_id": "job+3#4?5@6", "tenant": "helios", "profile": "stalled_sla", "payload": "Run 3"},
            {"job_id": "job 04", "tenant": "meridian", "profile": "closed_artifact_append", "payload": "Run 4"},
        ]
        out = uc3.run_use_case(jobs=(j for j in special_jobs), sla_attempts=2)
        self.assertEqual(out["metrics"]["completed_jobs"], 2)
        self.assertEqual(out["metrics"]["timed_out_within_sla"], 1)
        self.assertEqual(out["metrics"]["protocol_violations_blocked"], 1)
        self.assertEqual(out["metrics"]["protocol_violations_leaked_baseline"], 1)

        with self.assertRaises(ValueError):
            uc3.execute_gateway_batch([])
        with self.assertRaises(ValueError):
            uc3.execute_gateway_batch(special_jobs, sla_attempts=True)

        # Verify spoof IDs cannot collide with caller job_id='rogue-tenant' or tenant='rogue-context'.
        collision_jobs = [
            {"job_id": "rogue-tenant", "tenant": "acme", "profile": "cross_task_spoof", "payload": "p1"},
            {"job_id": "job-legit", "tenant": "rogue-context", "profile": "cross_context_spoof", "payload": "p2"},
        ]
        col_out = uc3.run_use_case(jobs=collision_jobs, sla_attempts=2)
        self.assertEqual(col_out["metrics"]["protocol_violations_blocked"], 2)
        self.assertEqual(col_out["metrics"]["tenant_isolation_breaches_taskstream"], 0)
        self.assertEqual(col_out["metrics"]["tenant_isolation_breaches_baseline"], 2)


class TestCLIAndBenchmarks(unittest.TestCase):
    def test_use_cases_runner_and_cli_json_and_text(self):
        # Verify unknown slug and bool seed raise ValueError even for empty slug lists
        with self.assertRaises(ValueError):
            run_all(slugs=["nonexistent_slug"])
        with self.assertRaises(ValueError):
            run_all(seed=True, slugs=[])

        proc_json = subprocess.run(
            [sys.executable, "-B", "-m", "use_cases", "--json", "--seed", "42"],
            cwd=str(REPO_ROOT),
            env=_offline_env(),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        self.assertEqual(proc_json.returncode, 0, proc_json.stderr)
        parsed = json.loads(proc_json.stdout)
        self.assertIn("use_cases", parsed)
        self.assertEqual(len(parsed["use_cases"]), 3)
        self.assertEqual({e["slug"] for e in parsed["use_cases"]}, set(USE_CASES_BY_SLUG))

        proc_single = subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "use_cases",
                "--case",
                uc2.SLUG,
                "--case",
                uc2.SLUG,
                "--json",
            ],
            cwd=str(REPO_ROOT),
            env=_offline_env(),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        self.assertEqual(proc_single.returncode, 0, proc_single.stderr)
        single = json.loads(proc_single.stdout)
        self.assertEqual([e["slug"] for e in single["use_cases"]], [uc2.SLUG])

        proc_text = subprocess.run(
            [sys.executable, "-B", "-m", "use_cases"],
            cwd=str(REPO_ROOT),
            env=_offline_env(),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        self.assertEqual(proc_text.returncode, 0, proc_text.stderr)
        for slug in USE_CASES_BY_SLUG:
            self.assertIn(slug, proc_text.stdout)

    def test_use_cases_hashseed_invariance(self):
        p1 = subprocess.run(
            [sys.executable, "-B", "-m", "use_cases", "--json", "--seed", "42"],
            cwd=str(REPO_ROOT),
            env=_offline_env(hash_seed="1"),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        p2 = subprocess.run(
            [sys.executable, "-B", "-m", "use_cases", "--json", "--seed", "42"],
            cwd=str(REPO_ROOT),
            env=_offline_env(hash_seed="42"),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        self.assertEqual(p1.returncode, 0, p1.stderr)
        self.assertEqual(p2.returncode, 0, p2.stderr)
        self.assertEqual(p1.stdout, p2.stdout)

    def test_benchmarks_cli_schema_timings_and_hashseed_quality_invariance(self):
        p1 = subprocess.run(
            [sys.executable, "-B", "-m", "benchmarks.bench_use_cases", "--json", "--runs", "5", "--seed", "42"],
            cwd=str(REPO_ROOT),
            env=_offline_env(hash_seed="1"),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        p2 = subprocess.run(
            [sys.executable, "-B", "-m", "benchmarks.bench_use_cases", "--json", "--runs", "5", "--seed", "42"],
            cwd=str(REPO_ROOT),
            env=_offline_env(hash_seed="42"),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        self.assertEqual(p1.returncode, 0, p1.stderr)
        self.assertEqual(p2.returncode, 0, p2.stderr)

        d1 = json.loads(p1.stdout)
        d2 = json.loads(p2.stdout)
        self.assertEqual(d1["runs"], 5)
        self.assertEqual(d1["seed"], 42)
        self.assertEqual(len(d1["benchmarks"]), 3)
        self.assertEqual({b["slug"] for b in d1["benchmarks"]}, set(USE_CASES_BY_SLUG))

        by_slug = {b["slug"]: b for b in d1["benchmarks"]}
        for b1, b2 in zip(d1["benchmarks"], d2["benchmarks"]):
            for key in ("mean_ms", "p50_ms", "p95_ms", "ops_per_sec", "peak_memory_kb", "baseline_mean_ms"):
                val = b1[key]
                self.assertIsInstance(val, (int, float))
                self.assertTrue(math.isfinite(val))
                self.assertGreater(val, 0.0)
            self.assertGreaterEqual(b1["p95_ms"], b1["p50_ms"])
            self.assertEqual(len(b1["scale_timings"]), 3)
            self.assertEqual(b1["quality_metrics"], b2["quality_metrics"])

        # Assert headline domain invariants inside benchmark quality_metrics on larger workloads
        q1 = by_slug[uc1.SLUG]["quality_metrics"]
        self.assertTrue(q1["taskstream_exact_match"])
        self.assertEqual(q1["taskstream_duplicate_parts"], 0)
        self.assertFalse(q1["naive_exact_match"])
        self.assertGreater(q1["naive_duplicate_parts"], 0)
        self.assertEqual(by_slug[uc1.SLUG]["scale_timings"][0]["total_drops"], 4)

        q2 = by_slug[uc2.SLUG]["quality_metrics"]
        self.assertEqual(q2["taskstream_completion_rate"], 1.0)
        self.assertLess(q2["stateless_baseline_completion_rate"], 1.0)
        self.assertEqual(q2["terminal_reopen_blocks"], q2["tickets_total"])

        q3 = by_slug[uc3.SLUG]["quality_metrics"]
        self.assertEqual(q3["interface_selection_accuracy_taskstream"], 1.0)
        self.assertEqual(q3["tenant_isolation_breaches_taskstream"], 0)
        self.assertGreater(q3["tenant_isolation_breaches_baseline"], 0)
        self.assertEqual(q3["protocol_violations_blocked"], q3["protocol_violations_leaked_baseline"])

        # Human-readable table mode succeeds cleanly
        proc_txt = subprocess.run(
            [sys.executable, "-B", "-m", "benchmarks.bench_use_cases", "--runs", "3"],
            cwd=str(REPO_ROOT),
            env=_offline_env(),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        self.assertEqual(proc_txt.returncode, 0, proc_txt.stderr)
        for slug in USE_CASES_BY_SLUG:
            self.assertIn(slug, proc_txt.stdout)

        # Invalid --runs (below 1 or above 1000) rejected cleanly via argparse (exit code 2)
        for bad_runs in ("0", "1001"):
            proc_bad = subprocess.run(
                [sys.executable, "-B", "-m", "benchmarks.bench_use_cases", "--runs", bad_runs],
                cwd=str(REPO_ROOT),
                env=_offline_env(),
                capture_output=True,
                text=True,
                encoding="utf-8",
                check=False,
            )
            self.assertEqual(proc_bad.returncode, 2)
            self.assertNotIn("Traceback", proc_bad.stderr)

        # Direct API rejects invalid arguments
        with self.assertRaises(ValueError):
            bench_use_cases.run_benchmarks(runs=0)
        with self.assertRaises(ValueError):
            bench_use_cases.run_benchmarks(runs=True)


if __name__ == "__main__":
    unittest.main()
