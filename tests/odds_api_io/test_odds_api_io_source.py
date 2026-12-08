import re
from typing import Any, Dict, List
from urllib.parse import parse_qs, urlsplit

import dlt
import pytest
import requests_mock

from sources.odds_api_io import odds_api_io_source
from sources.odds_api_io.helpers import OddsApiError
from tests.conftest import api_key_from_env
from tests.utils import assert_load_info, table_counts

BASE = "https://api.odds-api.io/v3"
FAKE_KEY = "test-key"


def event(event_id: int, date: str, status: str = "pending", league: str = "england-premier-league") -> Dict[str, Any]:
    return {
        "id": event_id,
        "home": f"Home {event_id}",
        "away": f"Away {event_id}",
        "date": date,
        "status": status,
        "sport": {"name": "Football", "slug": "football"},
        "league": {"name": "Premier League", "slug": league},
    }


def odds_event(event_id: int) -> Dict[str, Any]:
    return {
        "id": event_id,
        "bookmakerIds": {"Bet365": f"b365-{event_id}"},
        "urls": {"Bet365": f"https://example.com/{event_id}"},
        "bookmakers": {
            "Bet365": [
                {
                    "name": "ML",
                    "updatedAt": "2026-12-08T10:00:00Z",
                    "odds": [{"home": "2.10", "draw": "3.40", "away": "3.50"}],
                },
                {
                    "name": "Totals",
                    "updatedAt": "2026-12-08T10:00:00Z",
                    "odds": [{"hdp": 2.5, "over": "1.90", "under": "1.95"}],
                },
            ],
            "SingBet": [
                {
                    "name": "ML",
                    "updatedAt": "2026-12-08T09:59:00Z",
                    "odds": [{"home": "2.12", "draw": "3.35", "away": "3.45"}],
                },
            ],
        },
    }


def query(request: Any) -> Dict[str, str]:
    return {k: v[0] for k, v in parse_qs(urlsplit(request.url).query).items()}


@pytest.fixture
def api() -> Any:
    with requests_mock.Mocker() as mock:
        mock.get(
            f"{BASE}/sports", json=[{"name": "Football", "slug": "football"}, {"name": "Tennis", "slug": "tennis"}]
        )
        mock.get(
            f"{BASE}/bookmakers",
            json=[
                {"name": "Bet365", "active": True, "createdAt": "2025-01-01T00:00:00Z", "status": "ok", "reason": None},
                {
                    "name": "SingBet",
                    "active": True,
                    "createdAt": "2025-01-01T00:00:00Z",
                    "status": "ok",
                    "reason": None,
                },
            ],
        )
        mock.get(f"{BASE}/bookmakers/selected", json={"bookmakers": ["Bet365", "SingBet"], "count": 2})
        mock.get(
            f"{BASE}/leagues",
            json=[
                {"name": "Premier League", "slug": "england-premier-league", "eventsCount": 25},
                {"name": "LaLiga", "slug": "spain-laliga", "eventsCount": 0},
            ],
        )
        upcoming = [event(i, f"2026-12-{10 + i % 5:02d}T15:00:00Z") for i in range(1, 13)]
        upcoming.append(event(99, "2026-12-12T15:00:00Z", status="cancelled"))
        mock.get(f"{BASE}/events", json=upcoming)

        def multi(request: Any, context: Any) -> List[Dict[str, Any]]:
            ids = [int(i) for i in query(request)["eventIds"].split(",")]
            return [odds_event(i) for i in ids]

        mock.get(f"{BASE}/odds/multi", json=multi)

        def historical_events(request: Any, context: Any) -> List[Dict[str, Any]]:
            params = query(request)
            finished = [
                event(501, "2026-11-20T15:00:00Z", "settled", params["league"]),
                event(502, "2026-11-28T15:00:00Z", "settled", params["league"]),
                event(503, "2026-11-29T15:00:00Z", "cancelled", params["league"]),
            ]
            return [e for e in finished if params["from"] <= e["date"] <= params["to"]]

        mock.get(f"{BASE}/historical/events", json=historical_events)
        mock.get(
            re.compile(rf"{re.escape(BASE)}/historical/odds\?.*"),
            json=lambda r, c: odds_event(int(query(r)["eventId"])),
        )
        yield mock


def new_pipeline(name: str) -> dlt.Pipeline:
    return dlt.pipeline(pipeline_name=name, destination="duckdb", dataset_name=f"{name}_data", dev_mode=True)


def test_reference_resources(api: Any) -> None:
    pipeline = new_pipeline("odds_api_io_reference")
    source = odds_api_io_source(api_key=FAKE_KEY, sports=["football"])
    info = pipeline.run(source.with_resources("sports", "bookmakers", "leagues"))
    assert_load_info(info)
    counts = table_counts(pipeline)
    assert counts["sports"] == 2
    assert counts["bookmakers"] == 2
    assert counts["leagues"] == 2
    league_calls = [r for r in api.request_history if r.path == "/v3/leagues"]
    assert query(league_calls[0])["apiKey"] == FAKE_KEY


def test_events_and_batched_odds(api: Any) -> None:
    pipeline = new_pipeline("odds_api_io_odds")
    source = odds_api_io_source(api_key=FAKE_KEY, sports=["football"], markets=["ML", "Totals"])
    info = pipeline.run(source.with_resources("events", "odds"))
    assert_load_info(info)

    odds_calls = [r for r in api.request_history if r.path == "/v3/odds/multi"]
    assert [len(query(r)["eventIds"].split(",")) for r in odds_calls] == [10, 2]
    assert all(query(r)["bookmakers"] == "Bet365,SingBet" for r in odds_calls)
    assert all(query(r)["markets"] == "ML,Totals" for r in odds_calls)

    counts = table_counts(pipeline)
    assert counts["events"] == 13
    assert counts["odds"] == 12 * 3
    assert counts["odds__prices"] == 12 * 3

    events_call = next(r for r in api.request_history if r.path == "/v3/events")
    assert query(events_call)["status"] == "pending,live"
    assert "league" not in query(events_call)


def test_odds_merge_on_rerun(api: Any) -> None:
    pipeline = new_pipeline("odds_api_io_merge")
    source_args = dict(api_key=FAKE_KEY, sports=["football"], bookmakers=["Bet365", "SingBet"])
    assert_load_info(pipeline.run(odds_api_io_source(**source_args).with_resources("events", "odds")))
    assert_load_info(pipeline.run(odds_api_io_source(**source_args).with_resources("events", "odds")))
    counts = table_counts(pipeline)
    assert counts["events"] == 13
    assert counts["odds"] == 36
    assert not any(r.path == "/v3/bookmakers/selected" for r in api.request_history)


def test_events_filtered_by_leagues(api: Any) -> None:
    pipeline = new_pipeline("odds_api_io_leagues")
    source = odds_api_io_source(api_key=FAKE_KEY, sports=["football"], leagues=["england-premier-league", "unknown"])
    assert_load_info(pipeline.run(source.with_resources("events")))
    events_calls = [query(r) for r in api.request_history if r.path == "/v3/events"]
    assert [c["league"] for c in events_calls] == ["england-premier-league"]


def test_historical_resources_need_leagues(api: Any) -> None:
    assert not odds_api_io_source(api_key=FAKE_KEY).resources["historical_events"].selected
    source = odds_api_io_source(api_key=FAKE_KEY, leagues=["england-premier-league"])
    assert source.resources["historical_events"].selected
    assert source.resources["historical_odds"].selected


def test_historical_incremental(api: Any) -> None:
    pipeline = new_pipeline("odds_api_io_history")
    source_args = dict(
        api_key=FAKE_KEY,
        sports=["football"],
        leagues=["england-premier-league"],
        bookmakers=["Bet365"],
        historical_start_date="2026-10-01",
        historical_end_date="2026-12-01T00:00:00Z",
    )
    info = pipeline.run(odds_api_io_source(**source_args).with_resources("historical_events", "historical_odds"))
    assert_load_info(info)

    windows = [(query(r)["from"], query(r)["to"]) for r in api.request_history if r.path == "/v3/historical/events"]
    assert windows == [
        ("2026-10-01T00:00:00Z", "2026-10-31T00:00:00Z"),
        ("2026-10-31T00:00:00Z", "2026-11-30T00:00:00Z"),
        ("2026-11-30T00:00:00Z", "2026-12-01T00:00:00Z"),
    ]
    odds_event_ids = [query(r)["eventId"] for r in api.request_history if r.path == "/v3/historical/odds"]
    assert sorted(odds_event_ids) == ["501", "502"]

    counts = table_counts(pipeline)
    assert counts["historical_events"] == 3
    assert counts["historical_odds"] == 2 * 3

    api.reset_mock()
    pipeline.run(odds_api_io_source(**source_args).with_resources("historical_events", "historical_odds"))
    windows = [(query(r)["from"], query(r)["to"]) for r in api.request_history if r.path == "/v3/historical/events"]
    assert windows[0][0] == "2026-11-27T15:00:00Z"
    assert table_counts(pipeline)["historical_events"] == 3


def test_error_message_hides_api_key(api: Any) -> None:
    api.get(f"{BASE}/leagues", status_code=401, json={"error": "Invalid API key"})
    pipeline = new_pipeline("odds_api_io_error")
    with pytest.raises(Exception) as exc_info:
        pipeline.run(odds_api_io_source(api_key="secret-key-value").with_resources("leagues"))
    assert "Invalid API key" in str(exc_info.value)
    assert "secret-key-value" not in str(exc_info.value)
    cause = exc_info.value
    while cause.__cause__ is not None or cause.__context__ is not None:
        cause = cause.__cause__ or cause.__context__
        if isinstance(cause, OddsApiError):
            assert cause.status_code == 401
            break
    else:
        pytest.fail("OddsApiError not raised")


def test_rate_limit_waits_for_reset(api: Any, monkeypatch: Any) -> None:
    sleeps: List[float] = []
    monkeypatch.setattr("sources.odds_api_io.helpers.time.sleep", sleeps.append)
    api.get(
        f"{BASE}/leagues",
        [
            {"status_code": 429, "headers": {"Retry-After": "3"}, "json": {"error": "rate limit"}},
            {"json": [{"name": "Premier League", "slug": "england-premier-league", "eventsCount": 25}]},
        ],
    )
    pipeline = new_pipeline("odds_api_io_rate_limit")
    assert_load_info(pipeline.run(odds_api_io_source(api_key=FAKE_KEY).with_resources("leagues")))
    assert sleeps == [3.0]
    assert table_counts(pipeline)["leagues"] == 1


requires_api_key = pytest.mark.skipif(
    not api_key_from_env(),
    reason="set SOURCES__ODDS_API_IO__API_KEY to run tests against the live API",
)


@requires_api_key
def test_live_reference_and_odds() -> None:
    pipeline = new_pipeline("odds_api_io_live")
    source = odds_api_io_source(
        api_key=api_key_from_env(),
        sports=["football"],
        leagues=["england-premier-league"],
        markets=["ML"],
    )
    source.resources["events"].add_limit(1)
    info = pipeline.run(source.with_resources("sports", "bookmakers", "leagues", "events", "odds"))
    assert_load_info(info)
    counts = table_counts(pipeline)
    assert counts["sports"] > 0
    assert counts["bookmakers"] > 0
    assert counts["leagues"] > 0


@requires_api_key
def test_live_historical() -> None:
    pipeline = new_pipeline("odds_api_io_live_history")
    source = odds_api_io_source(
        api_key=api_key_from_env(),
        sports=["football"],
        leagues=["england-premier-league"],
        markets=["ML"],
        historical_start_date="2026-01-01",
        historical_end_date="2026-01-15",
    )
    info = pipeline.run(source.with_resources("historical_events"))
    assert_load_info(info)
    assert table_counts(pipeline)["historical_events"] > 0
