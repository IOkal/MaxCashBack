"""
TopCashback Canada scraper.

TCB's Canada category pages are paginated with `?page=N&orderBy=popularity`.
Plain `requests` calls and headless browsers get a 403 from the site's AWS WAF,
so CI runs this scraper in headed mode under Xvfb. We scrape the category
listing rate rather than the retailer detail page because the current data
model stores one current rate per retailer/source.
"""

import os
import re
import time
from urllib.parse import urljoin

from playwright.sync_api import Error as PlaywrightError, Page, sync_playwright

from base_scraper import BaseScraper, ScrapedRate

TCB_CANADA_URL = "https://www.topcashback.com/category/canada-retailers/"
TCB_BASE_URL = "https://www.topcashback.com"
MAX_PAGES = 30
RETRY_DELAYS = (5, 15, 30)
# Last verified full catalog (run #350). Also check the live total in case it grows.
BASELINE_RETAILERS = 223


class IncompletePage(RuntimeError):
    """The requested page is temporarily unavailable or has not finished loading."""


def parse_tcb_rate(text: str) -> tuple[float, bool, str]:
    """
    Parse TCB cashback text like "4% Cash Back", "Up to 6% Cash Back",
    "$13.97 Cash Back", or "No Cash Back".
    Returns (rate_value, is_up_to, rate_type).
    """
    normalized = " ".join(text.split()).strip()
    lowered = normalized.lower()
    is_up_to = "up to" in lowered

    if "no cash back" in lowered:
        return 0.0, False, "percentage"

    dollar_match = re.search(r"\$([\d.]+)", normalized)
    if dollar_match:
        return float(dollar_match.group(1)), is_up_to, "fixed"

    pct_match = re.search(r"([\d.]+)\s*%", normalized)
    if pct_match:
        return float(pct_match.group(1)), is_up_to, "percentage"

    return 0.0, is_up_to, "percentage"


class TCBScraper(BaseScraper):
    SOURCE_SLUG = "tcb"
    SOURCE_NAME = "TopCashback"
    REQUIRE_ATOMIC_BATCH = True

    def _read_page(self, page: Page, url: str, offset: int) -> tuple[list[dict], int]:
        response = page.goto(url, wait_until="domcontentloaded", timeout=30_000)
        if response is None:
            raise IncompletePage("No response")
        status = response.status
        if status == 408 or status >= 500:
            raise IncompletePage(f"HTTP {status}")
        if status >= 400:
            # No page beyond the advertised final one should ever be requested.
            raise RuntimeError(f"TopCashback returned HTTP {status} for {url}")

        # The initial document can be a 202. Wait for the actual catalog,
        # independent of background requests from analytics and ads.
        try:
            page.locator("a.cat-result .cat-result-info__rate").first.wait_for(
                state="attached", timeout=15_000
            )
            pagination = page.locator("#paginationPanel").inner_text(timeout=5_000)
        except PlaywrightError as exc:
            raise IncompletePage(f"Catalog not ready (initial HTTP {status})") from exc

        # e.g. "1 - 25 of 223 results". Check the range to detect repeated
        # pages and partially rendered lists even near the end of the catalog.
        match = re.search(r"(\d+)\s+of\s+(\d+)\s+results?", pagination.replace(",", ""), re.I)
        if not match:
            raise IncompletePage("Missing catalog result count")
        end, total = map(int, match.groups())
        cards = page.locator("a.cat-result").evaluate_all(
            """
            cards => cards.map(a => ({
                name: a.querySelector('.cat-result-info__name')?.textContent || '',
                rate: a.querySelector('.cat-result-info__rate')?.textContent || '',
                href: a.getAttribute('href') || '',
            }))
            """
        )
        if not cards or offset + len(cards) != end or end > total:
            raise IncompletePage(f"Got {len(cards)} cards after {offset}, expected through {end}/{total}")
        return cards, total

    def _fetch_page(self, page: Page, number: int, offset: int) -> tuple[list[dict], int]:
        url = f"{TCB_CANADA_URL}?page={number}&orderBy=popularity"
        for attempt in range(len(RETRY_DELAYS) + 1):
            try:
                return self._read_page(page, url, offset)
            except (PlaywrightError, IncompletePage) as exc:
                if attempt == len(RETRY_DELAYS):
                    raise RuntimeError(
                        f"TopCashback page {number} failed after {attempt + 1} attempts: {exc}"
                    ) from exc
                delay = RETRY_DELAYS[attempt]
                self.logger.warning("Page %d: %s. Retrying in %ds", number, exc, delay)
                time.sleep(delay)

    def _collect(self, page: Page) -> list[ScrapedRate]:
        rates: dict[str, ScrapedRate] = {}
        offset = 0
        expected = BASELINE_RETAILERS
        for number in range(1, MAX_PAGES + 1):
            cards, total = self._fetch_page(page, number, offset)
            expected = max(expected, total)
            offset += len(cards)
            self.logger.info("TopCashback page %d: %d/%d listings", number, offset, total)
            for card in cards:
                name = " ".join(card["name"].split())
                display = " ".join(card["rate"].split())
                href = card["href"].strip()
                if not name or not display or not href:
                    continue
                value, up_to, kind = parse_tcb_rate(display)
                if not value and "no cash back" not in display.lower():
                    continue  # Unknown formats must not overwrite a known rate with zero.
                url = urljoin(TCB_BASE_URL, href)
                rates[url] = ScrapedRate(name, value, kind, display, up_to, url)
            if offset == total:
                break
        else:
            raise RuntimeError(f"TopCashback pagination exceeded {MAX_PAGES} pages")

        if len(rates) * 10 < expected * 9:
            raise RuntimeError(
                f"TopCashback: only {len(rates)}/{expected} valid unique retailers, "
                "below 90%. Refusing to save."
            )
        return list(rates.values())

    def scrape(self) -> list[ScrapedRate]:
        headless = os.environ.get("TCB_HEADLESS", "false").lower() not in {
            "0",
            "false",
            "no",
        }

        with sync_playwright() as p:
            browser = p.chromium.launch(headless=headless)
            try:
                return self._collect(browser.new_page())
            finally:
                browser.close()


if __name__ == "__main__":
    scraper = TCBScraper()

    import sys

    if "--dry-run" in sys.argv:
        rates = scraper.scrape()
        print(f"\nScraped {len(rates)} stores from TopCashback Canada:\n")
        for rate in sorted(rates, key=lambda r: r.rate_value, reverse=True)[:20]:
            up_to = " (up to)" if rate.is_up_to else ""
            value_str = f"{rate.rate_value}%" if rate.rate_type == "percentage" else f"${rate.rate_value}"
            print(f"  {rate.store_name}: {value_str}{up_to} — {rate.rate_display}")
    else:
        scraper.run()
