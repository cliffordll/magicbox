#!/usr/bin/env python3
"""Unit coverage for the route-runtime E2E lifecycle helpers."""

from __future__ import annotations

import io
import unittest
from unittest import mock

import e2e_route_runtime as target


def worker_pool(max_per_pod: int = 1, minimum: int = 2, maximum: int = 3) -> dict:
    return {
        "spec": {
            "minReplicas": minimum,
            "maxReplicas": maximum,
            "capacity": {"maxRuntimesPerPod": max_per_pod},
        }
    }


def agent(replicas: int = 2) -> dict:
    return {"spec": {"revisions": [{"replicas": replicas}]}}


class CapacityPlanTests(unittest.TestCase):
    def test_default_acceptance_capacity_selects_one_route_and_three_workers(self) -> None:
        with (
            mock.patch.object(target, "ROUTE_COUNT_OVERRIDE", None),
            mock.patch.object(target, "EXPECTED_WORKER_PODS_OVERRIDE", None),
        ):
            plan = target.derive_capacity_plan(worker_pool(), agent())
        self.assertEqual(plan.route_count, 1)
        self.assertEqual(plan.expected_worker_pods, 3)
        self.assertEqual(plan.baseline_runtimes, 2)

    def test_larger_pool_selects_up_to_three_routes(self) -> None:
        with (
            mock.patch.object(target, "ROUTE_COUNT_OVERRIDE", None),
            mock.patch.object(target, "EXPECTED_WORKER_PODS_OVERRIDE", None),
        ):
            plan = target.derive_capacity_plan(
                worker_pool(max_per_pod=2, minimum=1, maximum=3), agent(replicas=1)
            )
        self.assertEqual(plan.route_count, 3)
        self.assertEqual(plan.expected_worker_pods, 2)

    def test_route_override_cannot_exceed_capacity(self) -> None:
        with (
            mock.patch.object(target, "ROUTE_COUNT_OVERRIDE", "2"),
            mock.patch.object(target, "EXPECTED_WORKER_PODS_OVERRIDE", None),
        ):
            with self.assertRaisesRegex(AssertionError, "exceeds available"):
                target.derive_capacity_plan(worker_pool(), agent())


class CleanupTests(unittest.TestCase):
    def test_release_command_is_argv_and_substitutes_opaque_ids(self) -> None:
        command_json = (
            '["platformctl", "routes", "release", "{route_id}", '
            '"--runtime", "{runtime_id}"]'
        )
        with mock.patch.object(target, "ROUTE_RELEASE_COMMAND_JSON", command_json):
            command = target.release_command("route one", "runtime-one")
        self.assertEqual(
            command,
            ["platformctl", "routes", "release", "route one", "--runtime", "runtime-one"],
        )

    def test_release_command_rejects_shell_text(self) -> None:
        with mock.patch.object(target, "ROUTE_RELEASE_COMMAND_JSON", "kubectl delete"):
            with self.assertRaisesRegex(AssertionError, "valid JSON"):
                target.release_command("route-one", "runtime-one")

    def test_runtime_control_commands_are_separate_argv_templates(self) -> None:
        with (
            mock.patch.object(
                target,
                "RUNTIME_STOP_COMMAND_JSON",
                '["platformctl","runtimes","stop","{runtime_id}","{route_id}"]',
            ),
            mock.patch.object(
                target,
                "RUNTIME_START_COMMAND_JSON",
                '["platformctl","runtimes","start","{runtime_id}","{route_id}"]',
            ),
        ):
            stop = target.runtime_control_command("stop", "runtime-one", "route-one")
            start = target.runtime_control_command("start", "runtime-one", "route-one")
        self.assertEqual(
            stop,
            ["platformctl", "runtimes", "stop", "runtime-one", "route-one"],
        )
        self.assertEqual(
            start,
            ["platformctl", "runtimes", "start", "runtime-one", "route-one"],
        )

    def test_cleanup_releases_only_tracked_routes(self) -> None:
        tracker = target.RouteTracker()
        tracker.record_result(target.RouteResult("route-one", "rt-one", False))
        tracker.record_result(target.RouteResult("route-two", "rt-two", False))
        with (
            mock.patch.object(target, "ROUTE_RELEASE_COMMAND_JSON", '["release"]'),
            mock.patch.object(target, "release_route") as release,
        ):
            target.cleanup_routes(tracker)
        self.assertEqual(release.call_count, 2)
        release.assert_has_calls(
            [mock.call("route-one", "rt-one"), mock.call("route-two", "rt-two")]
        )

    def test_tracker_deduplicates_route_ids(self) -> None:
        tracker = target.RouteTracker()
        tracker.record_route("route-one")
        tracker.record_route("route-one")
        self.assertEqual(tracker.route_ids, ["route-one"])


class PersistentLifecycleTests(unittest.TestCase):
    def test_released_route_is_stable_and_fresh_request_gets_new_route(self) -> None:
        original = target.RouteResult("route-one", "runtime-one", False)
        tracker = target.RouteTracker()
        tracker.record_result(original)
        responses = [
            (410, {"x-mbox-route-id": "route-one"}, b'{"error":"route_released"}'),
            (410, {"x-mbox-route-id": "route-one"}, b'{"error":"route_released"}'),
        ]
        fresh = target.RouteResult("route-two", "runtime-two", False)
        with (
            mock.patch.object(target, "release_route") as release,
            mock.patch.object(target, "request", side_effect=responses),
            mock.patch.object(target, "resolve_route", return_value=fresh),
        ):
            result = target.verify_released_route(original, tracker)
        release.assert_called_once_with("route-one", "runtime-one")
        self.assertEqual(result, fresh)
        self.assertEqual(tracker.runtime_for("route-two"), "runtime-two")

    def test_user_controlled_resume_keeps_runtime_stopped_until_explicit_start(
        self,
    ) -> None:
        original = target.RouteResult("route-one", "runtime-one", False)
        dormant_running = target.RouteResult("route-one", "runtime-one", False)
        resumed = target.RouteResult("route-one", "runtime-one", True, 2)
        tracker = target.RouteTracker()
        tracker.record_result(original)
        with (
            mock.patch.object(target, "DORMANT_WAIT_SECONDS", 10),
            mock.patch.object(target.time, "sleep"),
            mock.patch.object(target.time, "perf_counter", side_effect=[20.0, 22.5]),
            mock.patch.object(
                target,
                "runtime_state",
                side_effect=[
                    ("Running", "Running"),
                    ("Stopped", "Stopped"),
                    ("Stopped", "Stopped"),
                    ("Stopped", "Stopped"),
                ],
            ),
            mock.patch.object(
                target,
                "wait_for_runtime_state",
                side_effect=[("Stopped", "Stopped"), ("Running", "Running")],
            ),
            mock.patch.object(target, "control_runtime") as control,
            mock.patch.object(
                target,
                "request",
                side_effect=[
                    (
                        503,
                        {"x-mbox-route-id": "route-one", "retry-after": "2"},
                        b'{"error":"runtime_stopped"}',
                    ),
                    (
                        503,
                        {"x-mbox-route-id": "route-one", "retry-after": "2"},
                        b'{"error":"runtime_stopped"}',
                    ),
                ],
            ),
            mock.patch.object(
                target,
                "resolve_route",
                side_effect=[dormant_running, resumed],
            ),
        ):
            target.verify_user_controlled_resume(original, tracker)
        control.assert_has_calls(
            [
                mock.call("stop", "runtime-one", "route-one"),
                mock.call("start", "runtime-one", "route-one"),
            ]
        )
        self.assertEqual(
            tracker.lifecycle_results,
            [
                {
                    "run_id": target.RUN_ID,
                    "scenario": "user-controlled-runtime-resume",
                    "route_id_sha256": target.digest_id("route-one"),
                    "runtime_id_sha256": target.digest_id("runtime-one"),
                    "runtime_id_before_stop_sha256": target.digest_id("runtime-one"),
                    "runtime_id_after_start_sha256": target.digest_id("runtime-one"),
                    "desired_state_before_stop": "Running",
                    "phase_before_stop": "Running",
                    "desired_state_after_stop": "Stopped",
                    "phase_after_stop": "Stopped",
                    "desired_state_after_gateway_requests": "Stopped",
                    "phase_after_gateway_requests": "Stopped",
                    "desired_state_after_start": "Running",
                    "phase_after_start": "Running",
                    "client_wait_duration_ms": 2500.0,
                    "retry_count": 4,
                }
            ],
        )

    def test_report_contains_only_hashed_route_and_runtime_ids(self) -> None:
        tracker = target.RouteTracker()
        tracker.record_result(target.RouteResult("route-secret", "runtime-secret", True, 1))
        request_results = [
            {
                "run_id": target.RUN_ID,
                "scenario": "route-runtime",
                "requested_at": "2026-07-15T00:00:00+00:00",
                "status_code": 200,
                "first_byte_ms": 1.0,
                "response_duration_ms": 2.0,
                "retry_count": 1,
            }
        ]
        with mock.patch.object(target, "REQUEST_RESULTS", request_results):
            report = target.build_report(tracker, outcome="passed")
        self.assertNotIn("route-secret", str(report))
        self.assertNotIn("runtime-secret", str(report))
        self.assertEqual(report["summary"]["retry_count"], 1)

    def test_emit_report_writes_terminal_summary(self) -> None:
        tracker = target.RouteTracker()
        tracker.record_result(target.RouteResult("route-one", "runtime-one", False))
        output = io.StringIO()
        with (
            mock.patch.object(target, "REQUEST_RESULTS", []),
            mock.patch.object(target.sys, "stdout", output),
        ):
            target.emit_report(tracker, outcome="passed")
        summary = output.getvalue()
        self.assertIn("route runtime e2e passed", summary)
        self.assertIn("requests=0", summary)
        self.assertIn("routes=1", summary)


if __name__ == "__main__":
    unittest.main()
