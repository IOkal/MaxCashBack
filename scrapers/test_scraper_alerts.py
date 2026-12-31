from datetime import datetime, timedelta, timezone
from io import StringIO
import os
import unittest
from unittest.mock import call, mock_open, patch

import scraper_alerts as alerts


NOW = datetime(2026, 12, 31, 20, tzinfo=timezone.utc)
RUN = "https://github.com/example/repo/actions/runs/123"
LEGACY = f"The following scrapers failed during the [workflow run]({RUN}):\n\n- TopCashback\n"


def issue(number=1, age=timedelta(hours=12), **changes):
    return {
        "number": number,
        "created_at": (NOW - age).isoformat().replace("+00:00", "Z"),
        "title": "Scraper failure on 2026-12-31 08:00 UTC",
        "body": LEGACY,
        "user": {"login": "github-actions[bot]"},
        **changes,
    }


@patch("scraper_alerts.api")
class AlertTests(unittest.TestCase):
    def test_first_failure_opens_one_issue_and_repeats_are_quiet(self, api):
        api.return_value = {"number": 42}
        self.assertEqual(alerts.reconcile("tcb", "failure", [], RUN, NOW), ("Failed · #42", False))
        api.assert_called_once()
        fields = api.call_args.kwargs
        self.assertEqual(fields["labels"], ["scraper-alert"])
        self.assertIn(RUN, fields["body"])
        existing = issue(42, **fields)
        self.assertTrue(alerts.matches(existing, "tcb"))
        self.assertFalse(alerts.matches(existing, "gcr"))
        alerts.reconcile("tcb", "failure", [existing], RUN, NOW)
        alerts.reconcile("tcb", "skipped", [existing], RUN, NOW)
        api.assert_called_once()

    def test_escalates_only_once_starting_at_24_hours(self, api):
        active = issue(age=timedelta(hours=24))
        self.assertFalse(alerts.reconcile("tcb", "failure", [active], RUN,
                                          NOW - timedelta(seconds=1))[1])
        api.assert_not_called()
        self.assertTrue(alerts.reconcile("tcb", "failure", [active], RUN, NOW)[1])
        active.update(api.call_args.kwargs)
        self.assertTrue(active["title"].startswith("[24h+]"))
        self.assertFalse(alerts.reconcile("tcb", "failure", [active], RUN,
                                          NOW + timedelta(days=1))[1])
        api.assert_called_once()

    def test_recovery_closes_only_matching_bot_alerts(self, api):
        issues = [
            issue(1), issue(2, body="<!-- scraper-alert:tcb -->"),
            issue(3, user={"login": "human"}), issue(4, pull_request={}),
            issue(5, body=LEGACY + "- Aeroplan\n"), issue(6, body="<!-- scraper-alert:gcr -->"),
            issue(7, body="Unrelated"),
        ]
        self.assertEqual(alerts.reconcile("tcb", "success", issues, RUN, NOW), ("Recovered", False))
        self.assertEqual(api.call_args_list, [
            call("/1", state="closed", state_reason="completed"),
            call("/2", state="closed", state_reason="completed"),
        ])

    def test_legacy_duplicates_do_not_cause_premature_escalation(self, api):
        issues = [issue(1, age=timedelta(days=10)), issue(2)]
        result = alerts.reconcile("tcb", "failure", issues, RUN, NOW)
        self.assertEqual(result, ("Still failing · #2", False))
        api.assert_called_once_with("/1", state="closed", state_reason="not_planned")

    def test_failed_run_only_on_escalation_and_all_sources_are_reported(self, api):
        env = {f"OUTCOME_{slug.upper()}": "success" for slug in alerts.SOURCES}
        env.update(OUTCOME_TCB="failure", GITHUB_REPOSITORY="example/repo",
                   GITHUB_SERVER_URL="https://github.com", GITHUB_RUN_ID="123",
                   GITHUB_STEP_SUMMARY="summary.md")
        existing = issue(created_at="2000-01-01T00:00:00Z")
        api.return_value = [[existing]]
        with patch.dict(os.environ, env), patch("builtins.open", mock_open()) as output, \
                patch("sys.stdout", new_callable=StringIO) as log:
            with self.assertRaises(SystemExit) as error:
                alerts.main()
            self.assertEqual(error.exception.code, 1)
            self.assertIn("::error::TopCashback", log.getvalue())
            self.assertIn(call("| Air Miles | OK |"), output().write.call_args_list)
            existing.update(api.call_args.kwargs)
            alerts.main()
            self.assertIn("::warning::TopCashback", log.getvalue())
