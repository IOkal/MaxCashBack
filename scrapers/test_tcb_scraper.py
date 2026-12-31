import unittest
from unittest.mock import Mock, call, patch

from playwright.sync_api import TimeoutError as PlaywrightTimeout

from tcb_scraper import IncompletePage, TCBScraper


def cards(count, start=0):
    return [
        {"name": f"Store {i}", "rate": "Up to 3% Cash Back", "href": f"/shop-{i}/"}
        for i in range(start, start + count)
    ]


class TopCashbackTests(unittest.TestCase):
    def setUp(self):
        self.scraper = TCBScraper()
        self.scraper.logger = Mock()

    def test_waits_for_catalog_on_202_and_stops_at_last_page(self):
        page = Mock()
        page.goto.return_value.status = 202
        locator = page.locator.return_value
        locator.inner_text.return_value = "1 - 223 of 223 results"
        locator.evaluate_all.return_value = cards(223)
        rates = self.scraper._collect(page)
        locator.first.wait_for.assert_called_once()
        page.goto.assert_called_once()
        self.assertEqual(len(rates), 223)
        self.assertEqual(rates[0].rate_value, 3)
        self.assertTrue(rates[0].is_up_to)

    @patch("tcb_scraper.time.sleep")
    def test_timeout_retries_only_the_missing_page(self, sleep):
        page = Mock()
        page.goto.side_effect = [Mock(status=200), PlaywrightTimeout("timeout"),
                                 Mock(status=503), Mock(status=200)]
        locator = page.locator.return_value
        locator.inner_text.side_effect = ["1 - 200 of 223 results", "201 - 223 of 223 results"]
        locator.evaluate_all.side_effect = [cards(200), cards(23, 200)]
        self.assertEqual(len(self.scraper._collect(page)), 223)
        self.assertEqual([c.args[0].split("?")[1].split("&")[0] for c in page.goto.call_args_list],
                         ["page=1", "page=2", "page=2", "page=2"])
        self.assertEqual(sleep.call_args_list, [call(5), call(15)])

    @patch("tcb_scraper.time.sleep")
    def test_never_returns_partial_batch_even_after_90_percent(self, sleep):
        page = Mock()
        page.goto.return_value.status = 202
        locator = page.locator.return_value
        locator.first.wait_for.side_effect = [None] + [PlaywrightTimeout("empty")] * 4
        locator.inner_text.return_value = "1 - 210 of 223 results"
        locator.evaluate_all.return_value = cards(210)
        with self.assertRaisesRegex(RuntimeError, "page 2 failed after 4 attempts.*202"):
            self.scraper._collect(page)
        self.assertEqual(sleep.call_args_list, [call(5), call(15), call(30)])

    def test_repeated_page_or_bad_pagination(self):
        page = Mock()
        page.goto.return_value.status = 200
        locator = page.locator.return_value
        locator.evaluate_all.return_value = cards(25)
        for summary in ("1 - 25 of 223 results", "unavailable"):
            locator.inner_text.return_value = summary
            with self.assertRaises(IncompletePage):
                self.scraper._read_page(page, "https://example.org/", 25)

    def test_rejects_small_catalog_duplicates_and_unrecognized_rates(self):
        for batch in (cards(200), cards(200) + cards(23),
                      cards(200) + [dict(card, rate="see terms") for card in cards(23, 200)]):
            with patch.object(self.scraper, "_fetch_page", return_value=(batch, len(batch))):
                with self.assertRaisesRegex(RuntimeError, "below 90%"):
                    self.scraper._collect(Mock())

    def test_90_percent_of_larger_live_total_is_accepted(self):
        batch = cards(225) + cards(25, 25)
        batch[0]["rate"] = "$12.50 Cash Back"
        batch[1]["rate"] = "No Cash Back"
        with patch.object(self.scraper, "_fetch_page", return_value=(batch, 250)):
            rates = self.scraper._collect(Mock())
            self.assertEqual(len(rates), 225)
            self.assertEqual(rates[0].rate_type, "fixed")
            self.assertEqual(rates[1].rate_value, 0)
            batch[224] = batch[0]
            with self.assertRaisesRegex(RuntimeError, "224/250"):
                self.scraper._collect(Mock())

    def test_write_failure_rolls_back_previous_updates(self):
        with patch.object(self.scraper, "_fetch_page", return_value=(cards(223), 223)):
            rates = self.scraper._collect(Mock())
        with patch.object(self.scraper, "scrape", return_value=rates), \
                patch("db.psycopg2.connect") as connect, patch("db.get_source_id"), \
                patch("db.find_or_create_retailer"), \
                patch("db.upsert_cashback_rate", side_effect=[True, ValueError("bad row")]):
            with self.assertRaisesRegex(ValueError, "bad row"):
                self.scraper.run()
            connect.return_value.rollback.assert_called_once()
            connect.return_value.commit.assert_not_called()
