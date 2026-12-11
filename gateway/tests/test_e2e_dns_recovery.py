import subprocess
import unittest
from unittest.mock import Mock, patch

from e2e_dns_recovery import (
    ProbeResult, check_probe_logs, docker, timed_out_fault_request, verify_recovery, wait_for,
)


class DNSRecoveryEvidenceTests(unittest.TestCase):
    target = "/inline?probe=abc123"
    pid = "50"
    ip = "192.0.2.10"

    def log(self, message, *, pid="50", target=target):
        return (
            f"2026/11/17 12:00:00 [info] {pid}#50: *2 {message}, "
            f'client: 192.0.2.20, request: "GET {target} HTTP/1.1"'
        )

    def check(self, logs, result="503"):
        return check_probe_logs(logs, self.target, self.pid, result, self.ip)

    def test_accepts_recovery_and_confirmed_stuck_responses(self):
        resolution = self.log(f"dns resolver domain: dns-recovery.test to {self.ip}")
        empty = self.log("failed to set upstream: no valid upstream node")
        self.assertEqual(self.check(resolution, "200"), "200")
        self.assertEqual(self.check(f"{resolution}\n{empty}"), "503")

    def test_rejects_stale_or_unrelated_resolution_evidence(self):
        resolution = f"dns resolver domain: dns-recovery.test to {self.ip}"
        for unrelated in (
            self.log(resolution, pid="51"),
            self.log(resolution, target="/inline?probe=old"),
            self.log(f"{resolution}0"),
        ):
            with self.subTest(unrelated=unrelated):
                self.assertIn("without proof of DNS resolution", self.check(unrelated))

    def test_does_not_treat_any_503_as_the_bug(self):
        resolution = self.log(f"dns resolver domain: dns-recovery.test to {self.ip}")
        self.assertIn("without proof of an empty upstream", self.check(resolution))

    def test_fault_requires_resolver_error_for_same_domain_and_request(self):
        empty = self.log("failed to set upstream: no valid upstream node")
        timeout_error = "dns resolver domain: dns-recovery.test error: failed to receive reply: timeout"
        nx_error = "dns resolver domain: dns-recovery.test error: dns server error: 3 name error"
        for mode, matching, different in (
            ("timeout", timeout_error, nx_error),
            ("nxdomain", nx_error, timeout_error),
        ):
            with self.subTest(mode=mode):
                self.assertEqual(
                    check_probe_logs(
                        f"{empty}\n{self.log(matching)}",
                        self.target,
                        self.pid,
                        "503",
                        None,
                        dns_fault=mode,
                    ),
                    "503",
                )
                for unrelated in (
                    "",
                    self.log(different),
                    self.log(matching.replace("dns-recovery.test", "other.test")),
                    self.log(matching, target="/inline?probe=other"),
                    self.log(matching, pid="51"),
                ):
                    self.assertIn(
                        f"without proof of DNS {mode}",
                        check_probe_logs(
                            f"{empty}\n{unrelated}",
                            self.target,
                            self.pid,
                            "503",
                            None,
                            dns_fault=mode,
                        ),
                    )

    def test_reverse_control_rejects_backend_200_even_without_dns_log(self):
        probe = Mock(
            side_effect=[ProbeResult("200", self.check("", "200")), ProbeResult("503", "503")]
        )
        with self.assertRaisesRegex(RuntimeError, "unexpectedly returned 200"):
            wait_for(probe, "503", "restore original image", reject="200")
        probe.assert_called_once()

    def test_timed_out_probe_requires_both_gateway_logs_for_same_request_and_worker(self):
        timeout = self.log("dns resolver domain: dns-recovery.test error: timeout")
        empty = self.log("failed to set upstream: no valid upstream node")
        targets = ["/inline?probe=older", self.target]
        self.assertIsNone(timed_out_fault_request(timeout, targets, self.pid, "timeout"))
        self.assertIsNone(timed_out_fault_request(empty, targets, self.pid, "timeout"))
        self.assertIsNone(timed_out_fault_request(f"{timeout}\n{empty}", targets, "51", "timeout"))
        self.assertEqual(
            timed_out_fault_request(f"{timeout}\n{empty}", targets, self.pid, "timeout"),
            self.target,
        )

    @patch("e2e_dns_recovery.time.monotonic", side_effect=[0, 149, 151])
    def test_rejects_success_returned_after_deadline(self, _clock):
        probe = Mock(return_value=ProbeResult("200", "200"))
        with self.assertRaisesRegex(RuntimeError, "after the deadline"):
            wait_for(probe, "200", "restore patched image")
        probe.assert_called_once_with(150)

    @patch("e2e_dns_recovery.time.monotonic", side_effect=[147, 150])
    @patch("e2e_dns_recovery.subprocess.run")
    def test_docker_commands_share_remaining_phase_budget(self, run, _clock):
        run.return_value.stdout = "{}"
        self.assertEqual(docker("exec", deadline=150), "{}")
        self.assertEqual(run.call_args.kwargs["timeout"], 3)
        with self.assertRaises(subprocess.TimeoutExpired):
            docker("logs", deadline=150)
        run.assert_called_once()

    @patch("e2e_dns_recovery.time.monotonic", side_effect=[0, 1, 10, 149, 151])
    def test_stops_confirmations_when_recovery_deadline_expires(self, _clock):
        probe = Mock(return_value=ProbeResult("200", "200"))
        with self.assertRaisesRegex(RuntimeError, "recovery probe 1/10.*after the deadline"):
            verify_recovery(probe, "200", "inline", self.ip, expect_stuck=False)
        self.assertEqual([call.args for call in probe.call_args_list], [(150,), (150,)])
