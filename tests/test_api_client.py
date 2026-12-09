"""Tests for the API client. requests is mocked - no network, no Spark."""

import json

import pytest
import requests

from src import config
from src.api_client import (
    FatalApiError,
    FetchStats,
    IncompleteFetchError,
    NYC311Client,
)


# ----------------------------------------------------------------------
# Fakes
# ----------------------------------------------------------------------
class FakeResponse:
    def __init__(self, status_code=200, payload=None, headers=None, bad_json=False):
        self.status_code = status_code
        self._payload = payload if payload is not None else []
        self.headers = headers or {}
        self._bad_json = bad_json

    def json(self):
        if self._bad_json:
            raise ValueError("Expecting value: line 1 column 1")
        return self._payload


class FakeSession:
    """Returns queued responses in order and records the params it was called with."""

    def __init__(self, responses):
        self._responses = list(responses)
        self.headers = {}
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append(params)
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def make_client(responses, **kwargs):
    """Client with a fake session and a no-op sleep, so tests are instant."""
    slept = []
    client = NYC311Client(
        app_token="test-token",
        session=FakeSession(responses),
        sleep=slept.append,
        **kwargs,
    )
    return client, slept


def records(n, start=0):
    return [{"unique_key": str(start + i)} for i in range(n)]


# ----------------------------------------------------------------------
# Token handling
# ----------------------------------------------------------------------
def test_token_is_sent_as_header_not_query_param():
    client, _ = make_client([FakeResponse(payload=[])])
    assert client.session.headers["X-App-Token"] == "test-token"

    client.fetch_page(offset=0, where=None, page_number=1)
    params = client.session.calls[0]
    # The token must never appear in the query string.
    assert "X-App-Token" not in params
    assert "test-token" not in json.dumps(params)


def test_empty_token_is_rejected():
    with pytest.raises(ValueError, match="app_token is required"):
        NYC311Client(app_token="")


# ----------------------------------------------------------------------
# Pagination
# ----------------------------------------------------------------------
def test_order_is_always_sent_so_offset_paging_is_stable():
    """Without $order, Socrata offset paging can skip and repeat rows."""
    client, _ = make_client([FakeResponse(payload=[])])
    client.fetch_page(offset=0, where=None, page_number=1)
    assert client.session.calls[0]["$order"] == config.ORDER_BY


def test_paginates_until_short_page():
    client, _ = make_client(
        [
            FakeResponse(payload=records(3, 0)),   # full page
            FakeResponse(payload=records(3, 3)),   # full page
            FakeResponse(payload=records(1, 6)),   # short page -> stop
        ],
        page_size=3,
    )
    stats = FetchStats()
    pages = list(client.iter_pages(stats=stats))

    assert [len(p) for p in pages] == [3, 3, 1]
    assert stats.pages_fetched == 3
    assert stats.rows_read == 7
    assert [c["$offset"] for c in client.session.calls] == [0, 3, 6]


def test_stops_on_empty_first_page():
    client, _ = make_client([FakeResponse(payload=[])], page_size=3)
    stats = FetchStats()
    pages = list(client.iter_pages(stats=stats))

    assert pages == []            # nothing yielded
    assert stats.pages_fetched == 1
    assert stats.rows_read == 0


def test_exact_multiple_of_page_size_needs_a_final_empty_page():
    """A full last page is indistinguishable from "more to come", so the
    client must ask once more and get an empty page before stopping."""
    client, _ = make_client(
        [FakeResponse(payload=records(3)), FakeResponse(payload=[])], page_size=3
    )
    stats = FetchStats()
    pages = list(client.iter_pages(stats=stats))

    assert [len(p) for p in pages] == [3]
    assert stats.pages_fetched == 2


def test_where_clause_is_passed_through():
    client, _ = make_client([FakeResponse(payload=[])])
    client.fetch_page(offset=0, where=":updated_at >= '2026-12-01T00:00:00.000'", page_number=1)
    assert client.session.calls[0]["$where"] == ":updated_at >= '2026-12-01T00:00:00.000'"


def test_no_where_clause_omits_the_param():
    client, _ = make_client([FakeResponse(payload=[])])
    client.fetch_page(offset=0, where=None, page_number=1)
    assert "$where" not in client.session.calls[0]


def test_max_pages_guard_raises():
    """A $where that never exhausts must not loop forever."""
    client, _ = make_client(
        [FakeResponse(payload=records(1)) for _ in range(config.MAX_PAGES + 1)],
        page_size=1,
    )
    with pytest.raises(IncompleteFetchError, match="MAX_PAGES"):
        list(client.iter_pages())


# ----------------------------------------------------------------------
# Retries and backoff
# ----------------------------------------------------------------------
def test_retries_on_429_then_succeeds():
    client, slept = make_client(
        [
            FakeResponse(status_code=429),
            FakeResponse(status_code=429),
            FakeResponse(payload=records(2)),
        ]
    )
    recs, page = client.fetch_page(offset=0, where=None, page_number=1)

    assert len(recs) == 2
    assert page.retries == 2
    assert page.status_code == 200
    assert len(slept) == 2


@pytest.mark.parametrize("status", [500, 502, 503, 504])
def test_retries_on_5xx(status):
    client, _ = make_client(
        [FakeResponse(status_code=status), FakeResponse(payload=records(1))]
    )
    recs, page = client.fetch_page(offset=0, where=None, page_number=1)
    assert len(recs) == 1
    assert page.retries == 1


def test_honours_retry_after_header():
    client, slept = make_client(
        [
            FakeResponse(status_code=429, headers={"Retry-After": "7"}),
            FakeResponse(payload=records(1)),
        ]
    )
    client.fetch_page(offset=0, where=None, page_number=1)
    assert slept == [7.0]


def test_retry_after_is_capped():
    """A hostile or buggy Retry-After must not stall the job for an hour."""
    client, slept = make_client(
        [
            FakeResponse(status_code=429, headers={"Retry-After": "99999"}),
            FakeResponse(payload=records(1)),
        ]
    )
    client.fetch_page(offset=0, where=None, page_number=1)
    assert slept == [config.BACKOFF_MAX_S]


def test_non_numeric_retry_after_falls_back_to_exponential():
    client, slept = make_client(
        [
            FakeResponse(status_code=429, headers={"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}),
            FakeResponse(payload=records(1)),
        ]
    )
    client.fetch_page(offset=0, where=None, page_number=1)
    assert slept == [config.BACKOFF_BASE_S]


def test_backoff_is_exponential_and_capped():
    client, slept = make_client(
        [FakeResponse(status_code=503) for _ in range(6)], max_retries=5
    )
    with pytest.raises(IncompleteFetchError):
        client.fetch_page(offset=0, where=None, page_number=1)

    assert len(slept) == 5
    # 2, 4, 8, 16, 32 - strictly increasing, never above the cap.
    assert slept == sorted(slept)
    assert all(s <= config.BACKOFF_MAX_S for s in slept)


def test_retries_on_timeout_and_connection_error():
    client, _ = make_client(
        [
            requests.Timeout("read timed out"),
            requests.ConnectionError("connection reset"),
            FakeResponse(payload=records(1)),
        ]
    )
    recs, page = client.fetch_page(offset=0, where=None, page_number=1)
    assert len(recs) == 1
    assert page.retries == 2


def test_retries_on_truncated_json_body():
    """Socrata returns 200 with a truncated body under load."""
    client, _ = make_client(
        [FakeResponse(bad_json=True), FakeResponse(payload=records(1))]
    )
    recs, page = client.fetch_page(offset=0, where=None, page_number=1)
    assert len(recs) == 1
    assert page.retries == 1


def test_gives_up_after_max_retries_and_reports_incomplete():
    client, _ = make_client(
        [FakeResponse(status_code=503) for _ in range(4)], max_retries=3
    )
    with pytest.raises(IncompleteFetchError, match="watermark must not advance"):
        client.fetch_page(offset=0, where=None, page_number=1)


# ----------------------------------------------------------------------
# Fatal errors - must NOT retry
# ----------------------------------------------------------------------
@pytest.mark.parametrize("status", [400, 401, 403, 404])
def test_fatal_statuses_fail_immediately_without_retrying(status):
    """Retrying a bad token or a malformed $where only burns rate limit."""
    client, slept = make_client([FakeResponse(status_code=status)])
    with pytest.raises(FatalApiError):
        client.fetch_page(offset=0, where=None, page_number=1)

    assert slept == []                      # no backoff
    assert len(client.session.calls) == 1   # exactly one attempt


# ----------------------------------------------------------------------
# Page logging
# ----------------------------------------------------------------------
def test_page_result_captures_offset_rows_and_retries():
    client, _ = make_client(
        [FakeResponse(status_code=429), FakeResponse(payload=records(5))]
    )
    _, page = client.fetch_page(offset=20, where=None, page_number=3)

    assert page.page_number == 3
    assert page.offset == 20
    assert page.rows == 5
    assert page.retries == 1
    assert page.duration_s >= 0


def test_fetch_all_flattens_and_aggregates():
    client, _ = make_client(
        [FakeResponse(payload=records(2, 0)), FakeResponse(payload=records(1, 2))],
        page_size=2,
    )
    recs, stats = client.fetch_all()

    assert [r["unique_key"] for r in recs] == ["0", "1", "2"]
    assert stats.rows_read == 3
    assert stats.pages_fetched == 2
    assert len(stats.pages) == 2
