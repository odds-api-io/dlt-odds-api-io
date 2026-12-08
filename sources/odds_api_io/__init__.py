"""
Loads sports odds data from the Odds-API.io REST API (https://odds-api.io).

Available resources: sports, bookmakers, leagues, events, odds, historical_events, historical_odds
"""

from datetime import datetime, timedelta, timezone
from typing import Dict, Iterator, List, Optional, Sequence

import dlt
from dlt.common import logger
from dlt.common.typing import TDataItem, TDataItems
from dlt.sources import DltResource

from .helpers import (
    chunked,
    date_windows,
    flatten_event_odds,
    get_json,
    join_param,
    make_client,
    to_api_datetime,
)
from .settings import (
    BASE_URL,
    DEFAULT_EVENT_STATUSES,
    DEFAULT_HISTORICAL_START_DAYS_AGO,
    DEFAULT_MAX_RATE_LIMIT_WAIT_SECONDS,
    DEFAULT_SPORTS,
    EVENTS_PAGE_LIMIT,
    HISTORICAL_LAG_SECONDS,
    HISTORICAL_WINDOW_DAYS,
    MAX_BOOKMAKERS_PER_REQUEST,
    MAX_EVENT_IDS_PER_ODDS_REQUEST,
)

ODDS_PRIMARY_KEY = ("event_id", "bookmaker", "market")


@dlt.source(name="odds_api_io")
def odds_api_io_source(
    api_key: str = dlt.secrets.value,
    sports: Sequence[str] = DEFAULT_SPORTS,
    leagues: Optional[Sequence[str]] = None,
    bookmakers: Optional[Sequence[str]] = None,
    markets: Optional[Sequence[str]] = None,
    event_statuses: Sequence[str] = DEFAULT_EVENT_STATUSES,
    events_from: Optional[str] = None,
    events_to: Optional[str] = None,
    historical_start_date: Optional[str] = None,
    historical_end_date: Optional[str] = None,
    max_rate_limit_wait: int = DEFAULT_MAX_RATE_LIMIT_WAIT_SECONDS,
    base_url: str = BASE_URL,
) -> List[DltResource]:
    """
    Odds-API.io source: sports, leagues, bookmakers, events, current odds and historical closing odds.

    Args:
        api_key: Odds-API.io API key, read from `sources.odds_api_io.api_key` in secrets.toml.
        sports: Sport slugs to load leagues, events and odds for, e.g. ["football", "basketball"].
        leagues: League slugs, e.g. ["england-premier-league"]. Limits events to these leagues and is
            required by the historical resources, which are not selected without it.
        bookmakers: Bookmaker names for odds, e.g. ["Bet365", "SingBet"]. Defaults to the bookmakers
            selected on the API key (GET /bookmakers/selected).
        markets: Market names to keep in odds, e.g. ["ML", "Totals"]. Defaults to all markets.
        event_statuses: Event statuses to load for `events` and `odds`.
        events_from: Earliest event start (RFC 3339) for `events`. Defaults to the API default.
        events_to: Latest event start (RFC 3339) for `events`. The API defaults to 14 days ahead.
        historical_start_date: First date of the initial historical load (RFC 3339 or YYYY-MM-DD).
            Defaults to 7 days ago. Later runs continue from the last loaded event date.
        historical_end_date: Last date for historical loads. Defaults to now.
        max_rate_limit_wait: Longest total wait in seconds for the hourly rate limit window to reset
            after a 429 before failing.
        base_url: API base URL.

    Returns:
        List[DltResource]: The source resources.
    """
    client = make_client(api_key, base_url, max_rate_limit_wait)
    sport_slugs = [s.strip().lower() for s in sports if s and s.strip()]
    league_slugs = [s.strip() for s in leagues] if leagues else []
    league_filter = set(league_slugs)
    statuses = join_param(event_statuses)
    selected_bookmakers: List[str] = list(bookmakers) if bookmakers else []

    def resolve_bookmakers() -> List[str]:
        if not selected_bookmakers:
            response = get_json(client, "bookmakers/selected") or {}
            selected_bookmakers.extend(response.get("bookmakers") or [])
            if not selected_bookmakers:
                raise ValueError(
                    "No bookmakers configured. Set `bookmakers` in config.toml or select bookmakers"
                    " for your API key in the Odds-API.io dashboard."
                )
        return selected_bookmakers

    league_cache: Dict[str, List[TDataItem]] = {}

    def leagues_for_sport(sport: str) -> List[TDataItem]:
        if sport not in league_cache:
            league_cache[sport] = get_json(client, "leagues", {"sport": sport, "all": "true"}) or []
        return league_cache[sport]

    def configured_leagues_for_sport(sport: str) -> List[str]:
        return [lg["slug"] for lg in leagues_for_sport(sport) if lg.get("slug") in league_filter]

    def fetch_odds(path: str, ids_param: str, ids: str) -> Iterator[TDataItem]:
        for bookmaker_batch in chunked(resolve_bookmakers(), MAX_BOOKMAKERS_PER_REQUEST):
            params = {
                ids_param: ids,
                "bookmakers": join_param(bookmaker_batch),
                "markets": join_param(markets),
            }
            data = get_json(client, path, params, skip_statuses=(400, 404))
            if data is None:
                continue
            for event in data if isinstance(data, list) else [data]:
                yield from flatten_event_odds(event)

    @dlt.resource(name="sports", write_disposition="replace", primary_key="slug")
    def sports_resource() -> Iterator[TDataItems]:
        """All sports offered by the API."""
        yield get_json(client, "sports")

    @dlt.resource(name="bookmakers", write_disposition="replace", primary_key="name")
    def bookmakers_resource() -> Iterator[TDataItems]:
        """All bookmakers with their current feed status."""
        yield get_json(client, "bookmakers")

    @dlt.resource(name="leagues", write_disposition="replace", primary_key=("sport", "slug"))
    def leagues_resource() -> Iterator[TDataItems]:
        """Leagues of the configured sports, including leagues without upcoming events."""
        for sport in sport_slugs:
            yield [{**league, "sport": sport} for league in leagues_for_sport(sport)]

    @dlt.resource(name="events", write_disposition="merge", primary_key="id")
    def events_resource() -> Iterator[TDataItems]:
        """Events of the configured sports (and leagues), paged with limit and skip."""
        for sport in sport_slugs:
            league_params: List[Optional[str]] = [None]
            if league_filter:
                league_params = list(configured_leagues_for_sport(sport))
                if not league_params:
                    logger.info(f"No configured league belongs to sport {sport}, skipping it")
                    continue
            for league in league_params:
                skip = 0
                while True:
                    params = {
                        "sport": sport,
                        "league": league,
                        "status": statuses,
                        "from": events_from,
                        "to": events_to,
                        "limit": EVENTS_PAGE_LIMIT,
                        "skip": skip,
                    }
                    page = get_json(client, "events", params) or []
                    if page:
                        yield page
                    if len(page) < EVENTS_PAGE_LIMIT:
                        break
                    skip += EVENTS_PAGE_LIMIT

    @dlt.transformer(
        name="odds",
        data_from=events_resource,
        write_disposition="merge",
        primary_key=ODDS_PRIMARY_KEY,
    )
    def odds_resource(events: TDataItems) -> Iterator[TDataItem]:
        """Current odds for the loaded events, 10 events per request, one row per event, bookmaker and market."""
        event_ids = [
            str(e["id"])
            for e in (events if isinstance(events, list) else [events])
            if e.get("id") is not None and e.get("status") != "cancelled"
        ]
        for batch in chunked(event_ids, MAX_EVENT_IDS_PER_ODDS_REQUEST):
            yield from fetch_odds("odds/multi", "eventIds", ",".join(batch))

    @dlt.resource(name="historical_events", write_disposition="merge", primary_key="id")
    def historical_events_resource(
        updated: dlt.sources.incremental[str] = dlt.sources.incremental(
            "date",
            initial_value=to_api_datetime(
                historical_start_date or datetime.now(timezone.utc) - timedelta(days=DEFAULT_HISTORICAL_START_DAYS_AGO)
            ),
            lag=HISTORICAL_LAG_SECONDS,
        ),
    ) -> Iterator[TDataItems]:
        """Finished events of the configured leagues, loaded incrementally by event date in 30-day windows."""
        end = historical_end_date or datetime.now(timezone.utc)
        for sport in sport_slugs:
            for league in configured_leagues_for_sport(sport):
                for window_from, window_to in date_windows(updated.start_value, end, HISTORICAL_WINDOW_DAYS):
                    params = {"sport": sport, "league": league, "from": window_from, "to": window_to}
                    page = get_json(client, "historical/events", params, skip_statuses=(404,))
                    if page:
                        yield page

    @dlt.transformer(
        name="historical_odds",
        data_from=historical_events_resource,
        write_disposition="merge",
        primary_key=ODDS_PRIMARY_KEY,
    )
    def historical_odds_resource(events: TDataItems) -> Iterator[TDataItem]:
        """Closing odds for each finished event, one row per event, bookmaker and market."""
        for event in events if isinstance(events, list) else [events]:
            if event.get("id") is None or event.get("status") == "cancelled":
                continue
            yield from fetch_odds("historical/odds", "eventId", str(event["id"]))

    resources: List[DltResource] = [
        sports_resource,
        bookmakers_resource,
        leagues_resource,
        events_resource,
        odds_resource,
        historical_events_resource,
        historical_odds_resource,
    ]
    if not league_filter:
        for resource in resources[-2:]:
            resource.selected = False
    return resources
