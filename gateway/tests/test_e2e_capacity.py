#!/usr/bin/env python3
"""Unit coverage for the safe Gateway capacity result contract."""

from __future__ import annotations

import unittest

import e2e_capacity as target


def result(
    *,
    status: int = 200,
    complete: bool = True,
    error_class: str | None = None,
) -> dict[str, object]:
    return {
        "run_id": "run-one",
        "scenario": "target_concurrency",
        "requested_at": "2026-07-15T00:00:00+00:00",
        "status": status,
        "headers_seconds": 0.01,
        "first_event_seconds": 0.02,
        "total_seconds": 0.03,
        "complete": complete,
        "retry_count": 0,
        "error_class": error_class,
        "_route_id": "route-secret",
        "_runtime_id": "runtime-secret",
    }


class ErrorClassificationTests(unittest.TestCase):
    def test_distinguishes_capacity_failure_sources(self) -> None:
        self.assertEqual(
            target.classify_error(429, {"x-gateway-ratelimit-limit": "1"}, None, False),
            "gateway_rate_limit",
        )
        self.assertEqual(target.classify_error(429, {}, None, False), "manager_429")
        self.assertEqual(
            target.classify_error(503, {}, "runtime_provisioning", False),
            "platform_unavailable",
        )
        self.assertEqual(target.classify_error(502, {}, None, False), "process_failure")


class CapacityReportTests(unittest.TestCase):
    def test_report_keeps_failure_evidence_and_hashes_internal_ids(self) -> None:
        report = target.summarize(
            results=[
                result(),
                result(status=503, complete=False, error_class="platform_unavailable"),
            ],
            errors=["TimeoutError"],
            duration=1.0,
            concurrency=2,
            metrics={},
        )
        self.assertEqual(report["success_rate"], round(1 / 3, 6))
        self.assertEqual(report["error_class_counts"], {"platform_unavailable": 1})
        self.assertEqual(report["request_exception_counts"], {"TimeoutError": 1})
        request_result = report["request_results"][0]
        self.assertNotIn("route-secret", str(request_result))
        self.assertNotIn("runtime-secret", str(request_result))
        self.assertEqual(len(request_result["route_id_sha256"]), 64)
        self.assertEqual(len(request_result["runtime_id_sha256"]), 64)

    def test_empty_percentile_is_zero(self) -> None:
        self.assertEqual(target.percentile([], 0.95), 0.0)


if __name__ == "__main__":
    unittest.main()
