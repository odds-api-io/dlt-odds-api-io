from datetime import datetime, timezone

from requests import Response

from sources.odds_api_io.helpers import (
    chunked,
    date_windows,
    flatten_event_odds,
    seconds_until_reset,
    wait_on_rate_limit,
)


def make_response(status: int, headers: dict) -> Response:
    response = Response()
    response.status_code = status
    response.headers.update(headers)
    return response


def test_seconds_until_reset_reads_ratelimit_reset() -> None:
    now = datetime(2026, 12, 8, 10, 0, 0, tzinfo=timezone.utc)
    response = make_response(429, {"X-RateLimit-Reset": "2026-12-08T10:05:00Z"})
    assert seconds_until_reset(response, now) == 301.0


def test_seconds_until_reset_prefers_retry_after() -> None:
    response = make_response(429, {"Retry-After": "12", "X-RateLimit-Reset": "2030-01-01T00:00:00Z"})
    assert seconds_until_reset(response) == 12.0


def test_seconds_until_reset_without_headers() -> None:
    assert seconds_until_reset(make_response(429, {})) is None


def test_wait_on_rate_limit_retries_after_reset() -> None:
    responses = [make_response(429, {"Retry-After": "5"}), make_response(200, {})]
    sleeps = []
    send = wait_on_rate_limit(lambda request, **kw: responses.pop(0), 60, sleeps.append)
    assert send(object()).status_code == 200
    assert sleeps == [5.0]


def test_wait_on_rate_limit_gives_up_past_max_wait() -> None:
    sleeps = []
    send = wait_on_rate_limit(lambda request, **kw: make_response(429, {"Retry-After": "120"}), 60, sleeps.append)
    assert send(object()).status_code == 429
    assert sleeps == []


def test_date_windows_split_into_chunks() -> None:
    windows = list(date_windows("2026-01-01", "2026-03-01T00:00:00Z", 30))
    assert windows == [
        ("2026-01-01T00:00:00Z", "2026-01-31T00:00:00Z"),
        ("2026-01-31T00:00:00Z", "2026-03-01T00:00:00Z"),
    ]


def test_date_windows_empty_when_start_after_end() -> None:
    assert list(date_windows("2026-03-01", "2026-01-01", 30)) == []


def test_chunked() -> None:
    assert list(chunked(list(range(23)), 10)) == [list(range(10)), list(range(10, 20)), [20, 21, 22]]


def test_flatten_event_odds_unpivots_bookmakers() -> None:
    event = {
        "id": 1,
        "bookmakerIds": {"Bet365": "b-1"},
        "urls": {"Bet365": "https://example.com/1"},
        "bookmakers": {
            "Bet365": [
                {
                    "name": "ML",
                    "updatedAt": "2026-12-08T10:00:00Z",
                    "odds": [{"home": "1.9", "draw": "3.4", "away": "4.2"}],
                },
                {
                    "name": "Totals",
                    "updatedAt": "2026-12-08T10:00:00Z",
                    "odds": [{"hdp": 2.5, "over": "1.8", "under": "2.0"}],
                },
            ],
            "SingBet": [{"name": "ML", "updatedAt": "2026-12-08T09:00:00Z", "odds": []}],
        },
    }
    rows = list(flatten_event_odds(event))
    assert [(r["bookmaker"], r["market"]) for r in rows] == [("Bet365", "ML"), ("Bet365", "Totals"), ("SingBet", "ML")]
    assert rows[0]["bookmaker_event_id"] == "b-1"
    assert rows[0]["bookmaker_url"] == "https://example.com/1"
    assert rows[2]["bookmaker_event_id"] is None
    assert rows[1]["prices"] == [{"hdp": 2.5, "over": "1.8", "under": "2.0"}]
