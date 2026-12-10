"""Socrata SODA client for the NYC 311 dataset.

Pure Python - no Spark - so it can be unit tested locally with mocked
responses (see tests/test_api_client.py).

Two things this module is careful about:

1. Pagination correctness. Socrata $offset paging is only stable if you also
   pass $order; without it the server may return rows in a different order
   per page, silently skipping and duplicating records. We always pass
   config.ORDER_BY (:updated_at,:id - see config.py for why not unique_key).

2. Honest failure. If a page cannot be fetched after all retries we raise
   IncompleteFetchError. The caller must NOT advance the watermark on an
   incomplete fetch, otherwise those records are lost forever.
"""

import logging
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, Iterator, List, Optional

import requests

from . import config

log = logging.getLogger(__name__)


class IncompleteFetchError(RuntimeError):
    """A page failed after all retries. The run must be treated as incomplete."""


class FatalApiError(RuntimeError):
    """Non-retryable client error (400/401/403/404) - config or token problem."""


@dataclass
class PageResult:
    """One page attempt, for ops.api_page_log. No token, no URL with token."""

    page_number: int
    offset: int
    rows: int
    status_code: Optional[int]
    retries: int
    duration_s: float
    error_message: Optional[str] = None


@dataclass
class FetchStats:
    """Aggregate of a whole paginated fetch."""

    pages_fetched: int = 0
    rows_read: int = 0
    total_retries: int = 0
    pages: List[PageResult] = field(default_factory=list)


class NYC311Client:
    """Paginated reader for the 311 dataset."""

    def __init__(
        self,
        app_token: str,
        base_url: str = config.API_BASE_URL,
        page_size: int = config.PAGE_SIZE,
        timeout_s: int = config.REQUEST_TIMEOUT_S,
        max_retries: int = config.MAX_RETRIES,
        session: Optional[requests.Session] = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        if not app_token:
            raise ValueError("app_token is required; see config.get_app_token()")

        self.base_url = base_url
        self.page_size = page_size
        self.timeout_s = timeout_s
        self.max_retries = max_retries
        # Injected so tests run instantly instead of actually sleeping.
        self._sleep = sleep

        self.session = session or requests.Session()
        # Token travels as a header, never in the query string, so it cannot
        # leak into server access logs or a screenshot of a URL.
        self.session.headers.update(
            {
                "X-App-Token": app_token,
                "Accept": "application/json",
                "User-Agent": config.USER_AGENT,
            }
        )

    # ------------------------------------------------------------------
    # Backoff
    # ------------------------------------------------------------------
    def _backoff_seconds(self, attempt: int, response: Optional[requests.Response]) -> float:
        """Exponential backoff, but obey Retry-After when the server sends it."""
        if response is not None:
            retry_after = response.headers.get("Retry-After")
            if retry_after:
                try:
                    # Socrata sends delay-seconds. A date form would need
                    # parsing; we fall back to exponential if it is not a number.
                    return min(float(retry_after), config.BACKOFF_MAX_S)
                except ValueError:
                    pass
        return min(config.BACKOFF_BASE_S * (2 ** attempt), config.BACKOFF_MAX_S)

    # ------------------------------------------------------------------
    # One page, with retries
    # ------------------------------------------------------------------
    def fetch_page(self, offset: int, where: Optional[str], page_number: int) -> tuple:
        """Fetch a single page. Returns (records, PageResult).

        Retries on 429 and 5xx and on transport errors. Raises FatalApiError
        immediately on 400/401/403/404 - retrying a bad token or a bad $where
        just wastes quota. Raises IncompleteFetchError when retries run out.
        """
        params = {
            "$select": config.SELECT_CLAUSE,
            "$order": config.ORDER_BY,
            "$limit": self.page_size,
            "$offset": offset,
        }
        if where:
            params["$where"] = where

        started = time.monotonic()
        retries = 0
        last_error = None
        last_status = None

        for attempt in range(self.max_retries + 1):
            response = None
            try:
                response = self.session.get(
                    self.base_url, params=params, timeout=self.timeout_s
                )
                last_status = response.status_code

                if response.status_code == 200:
                    records = response.json()
                    return records, PageResult(
                        page_number=page_number,
                        offset=offset,
                        rows=len(records),
                        status_code=200,
                        retries=retries,
                        duration_s=round(time.monotonic() - started, 3),
                    )

                # 4xx other than 429 will never succeed on retry.
                if 400 <= response.status_code < 500 and response.status_code != 429:
                    raise FatalApiError(
                        f"Non-retryable HTTP {response.status_code} at offset {offset}. "
                        "Check the app token and the $where clause."
                    )

                if response.status_code not in config.RETRY_STATUS_CODES:
                    raise FatalApiError(
                        f"Unexpected HTTP {response.status_code} at offset {offset}."
                    )

                last_error = f"HTTP {response.status_code}"

            except FatalApiError:
                raise
            except (requests.Timeout, requests.ConnectionError) as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                last_status = None
            except ValueError as exc:
                # 200 but body was not valid JSON - Socrata does this when it
                # truncates a response under load. Retryable.
                last_error = f"Invalid JSON: {exc}"

            if attempt < self.max_retries:
                wait = self._backoff_seconds(attempt, response)
                retries += 1
                log.warning(
                    "page %s offset %s failed (%s), retry %s/%s in %.1fs",
                    page_number, offset, last_error, retries, self.max_retries, wait,
                )
                self._sleep(wait)

        duration = round(time.monotonic() - started, 3)
        raise IncompleteFetchError(
            f"Page {page_number} at offset {offset} failed after "
            f"{self.max_retries} retries ({last_error}) in {duration}s. "
            "Run is incomplete; watermark must not advance."
        )

    # ------------------------------------------------------------------
    # All pages
    # ------------------------------------------------------------------
    def iter_pages(
        self, where: Optional[str] = None, stats: Optional[FetchStats] = None
    ) -> Iterator[List[Dict]]:
        """Yield pages of records until a short or empty page ends the fetch.

        A page shorter than page_size means we have reached the end of the
        result set - that is the only stop condition we trust, because the
        total count query on this dataset is expensive and sometimes 503s.
        """
        stats = stats if stats is not None else FetchStats()
        offset = 0
        page_number = 1

        while page_number <= config.MAX_PAGES:
            records, result = self.fetch_page(offset, where, page_number)
            stats.pages.append(result)
            stats.pages_fetched += 1
            stats.rows_read += result.rows
            stats.total_retries += result.retries

            log.info(
                "page %s offset %s -> %s rows in %.1fs (%s retries)",
                page_number, offset, result.rows, result.duration_s, result.retries,
            )

            if records:
                yield records

            # Short or empty page = last page.
            if result.rows < self.page_size:
                return

            offset += self.page_size
            page_number += 1
            if config.POLITE_DELAY_S:
                self._sleep(config.POLITE_DELAY_S)

        raise IncompleteFetchError(
            f"Hit MAX_PAGES ({config.MAX_PAGES}) without exhausting the result "
            "set. Narrow the window or raise MAX_PAGES deliberately."
        )

    def fetch_all(self, where: Optional[str] = None) -> tuple:
        """Convenience wrapper: returns (all_records, FetchStats).

        Fine for our window (tens of thousands of rows). For a much larger
        window you would want the iter_pages generator and a write per page.
        """
        stats = FetchStats()
        records: List[Dict] = []
        for page in self.iter_pages(where=where, stats=stats):
            records.extend(page)
        return records, stats
