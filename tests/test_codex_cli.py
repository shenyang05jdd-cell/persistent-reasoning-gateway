import io
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import codex_cli


class FakeStdin:
    def __init__(self):
        self.messages = []
        self.closed = False

    def write(self, text):
        self.messages.append(json.loads(text))
        return len(text)

    def flush(self):
        return None

    def close(self):
        self.closed = True


class FakeProcess:
    def __init__(self, lines, return_code):
        self.stdout = io.StringIO("\n".join(json.dumps(line) for line in lines))
        self.stdin = FakeStdin()
        self.return_code = return_code
        self.killed = False

    def wait(self, timeout=None):
        return self.return_code

    def kill(self):
        self.killed = True


class CodexCliTests(unittest.TestCase):
    def test_quota_notice_classification_does_not_match_generic_429(self):
        self.assertIsNone(codex_cli.quota_notice_kind("HTTP 429 rate limit; retry in 30 seconds."))
        self.assertEqual(
            codex_cli.quota_notice_kind("You have hit your Codex usage limit. Try again at 17:00 UTC."),
            "subscription_usage_limit",
        )
        self.assertEqual(codex_cli.quota_notice_kind("Codex 额度已用完，将在 18:00 重置"), "subscription_usage_limit")

    def test_rate_limit_response_uses_codex_windows_and_official_usage_flag(self):
        now = 1_800_000_000.0
        primary_reset = int(now + 3600)
        secondary_reset = int(now + 86400)
        parsed = codex_cli.parse_rate_limit_response({
            "ordinaryUsageAllowed": False,
            "rateLimitsByLimitId": {
                "codex": {
                    "primary": {"usedPercent": 100, "resetsAt": primary_reset, "windowDurationMins": 300},
                    "secondary": {"usedPercent": 40, "resetsAt": secondary_reset, "windowDurationMins": 10080},
                }
            },
        }, now=now)
        self.assertFalse(parsed["ordinary_usage_allowed"])
        self.assertEqual(parsed["reset_epoch"], primary_reset)
        self.assertEqual(parsed["five_hour_used_percent"], 100)
        self.assertEqual(parsed["five_hour_reset_epoch"], primary_reset)
        self.assertTrue(parsed["reset_at"].endswith("Z"))

    def test_null_ordinary_usage_status_stays_unknown_even_with_a_reset_time(self):
        now = 1_800_000_000.0
        parsed = codex_cli.parse_rate_limit_response({
            "ordinaryUsageAllowed": None,
            "rateLimits": {"primary": {"usedPercent": 0, "resetsAt": int(now + 3600), "windowDurationMins": 300}},
        }, now=now)
        self.assertIsNone(parsed["ordinary_usage_allowed"])
        self.assertEqual(parsed["five_hour_reset_epoch"], int(now + 3600))

    def test_rate_limit_parser_does_not_mistake_another_explicit_window_for_five_hours(self):
        now = 1_800_000_000.0
        parsed = codex_cli.parse_rate_limit_response({
            "ordinaryUsageAllowed": True,
            "rateLimits": {"primary": {"usedPercent": 95, "resetsAt": int(now + 3600), "windowDurationMins": 60}},
        }, now=now)
        self.assertIsNone(parsed["five_hour_used_percent"])
        self.assertFalse(parsed["five_hour_window_found"])

    def test_rate_limit_reader_uses_read_only_app_server_request(self):
        future = datetime.now(timezone.utc) + timedelta(hours=5)
        reset_epoch = int(future.timestamp())
        process = FakeProcess([
            {"jsonrpc": "2.0", "id": 1, "result": {}},
            {"jsonrpc": "2.0", "id": 2, "result": {
                "ordinaryUsageAllowed": False,
                "rateLimitsByLimitId": {"codex": {"primary": {"usedPercent": 100, "resetsAt": reset_epoch, "windowDurationMins": 300}}},
            }},
        ], 0)
        with patch.object(codex_cli.subprocess, "Popen", return_value=process):
            result = codex_cli.read_account_rate_limits("codex.exe")
        self.assertFalse(result["ordinary_usage_allowed"])
        self.assertEqual(process.stdin.messages[2]["method"], "account/rateLimits/read")
        self.assertNotIn("supportsLunaReserve", process.stdin.messages[2]["params"])
        self.assertTrue(process.stdin.messages[2]["params"]["excludeResetCreditDetails"])
        self.assertTrue(process.stdin.messages[0]["params"]["capabilities"]["experimentalApi"])
        self.assertTrue(process.stdin.closed)

    def test_rate_limit_reset_timestamp_requires_integer_seconds(self):
        self.assertIsNone(codex_cli.normalize_usage_reset(True))
        self.assertIsNone(codex_cli.normalize_usage_reset(1_800_000_000.0))
        self.assertEqual(codex_cli.normalize_usage_reset(1_800_000_000)[1], 1_800_000_000.0)

    def test_thread_reader_classifies_saved_quota_failure(self):
        session_id = "12345678-1234-5678-1234-567812345678"
        process = FakeProcess([
            {"jsonrpc": "2.0", "id": 1, "result": {}},
            {"jsonrpc": "2.0", "id": 2, "result": {"data": [{"status": "failed", "error": {"codexErrorInfo": "usageLimitExceeded", "message": "usage limit reached"}}]}},
        ], 0)
        with patch.object(codex_cli.subprocess, "Popen", return_value=process):
            result = codex_cli.read_thread_status("codex.exe", session_id, ".")
        self.assertEqual(result["status"], "failed")
        self.assertTrue(result["quota_error"])
        self.assertEqual(process.stdin.messages[2]["method"], "thread/turns/list")
        self.assertEqual(process.stdin.messages[2]["params"]["limit"], 1)
        self.assertEqual(process.stdin.messages[2]["params"]["sortDirection"], "desc")

    def test_resume_command_uses_saved_session_and_one_continuation_prompt(self):
        args = codex_cli.build_resume_args("codex", "12345678-1234-5678-1234-567812345678")
        self.assertEqual(args[:4], ["codex", "exec", "--json", "resume"])
        self.assertEqual(args[4], "12345678-1234-5678-1234-567812345678")
        self.assertIn("avoid repeating completed actions", args[5])

    def test_resume_result_requires_successful_turn_and_marks_quota_stop(self):
        session_id = "12345678-1234-5678-1234-567812345678"
        with tempfile.TemporaryDirectory() as directory:
            completed = FakeProcess([{"type": "turn.completed"}], 0)
            with patch.object(codex_cli.subprocess, "Popen", return_value=completed):
                result = codex_cli.run_resume("codex.exe", session_id, directory)
            self.assertEqual(result["status"], "needs_review")

            failed = FakeProcess([{"type": "turn.failed", "error": {"message": "Codex usage limit reached; resets at 17:00."}}], 1)
            with patch.object(codex_cli.subprocess, "Popen", return_value=failed):
                result = codex_cli.run_resume("codex.exe", session_id, directory)
            self.assertEqual(result["status"], "quota_still_exhausted")
            self.assertEqual(result["exit_code"], 1)


if __name__ == "__main__":
    unittest.main()
