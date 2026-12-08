"""Odds-API.io source helpers"""

import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple

from dlt.common import logger
from dlt.common.typing import TDataItem
from dlt.sources.helpers.requests import Client, Response
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.auth import APIKeyAuth

from .settings import API_DATETIME_FORMAT


class OddsApiError(Exception):
    """Raised when Odds-API.io answers with an error status. The message never contains the API key."""

    def __init__(self, status_code: int, path: str, message: str) -> None:
        self.status_code = status_code
        self.path = path
        super().__init__(f"Odds-API.io returned {status_code} for {path}: {message}")


def seconds_until_reset(response: Response, now: Optional[datetime] = None) -> Optional[float]:
    """Seconds to wait before the rate limit window resets, from `Retry-After` or `X-RateLimit-Reset`."""
    now = now or datetime.now(timezone.utc)
    retry_after = response.headers.get("Retry-After")
    if retry_after:
        try:
            return max(float(retry_after), 0.0)
        except ValueError:
            try:
                return max((parsedate_to_datetime(retry_after) - now).total_seconds(), 0.0)
            except (TypeError, ValueError):
                pass
    reset = response.headers.get("X-RateLimit-Reset")
    if reset:
        try:
            reset_at = datetime.fromisoformat(reset.replace("Z", "+00:00"))
        except ValueError:
            return None
        if reset_at.tzinfo is None:
            reset_at = reset_at.replace(tzinfo=timezone.utc)
        return max((reset_at - now).total_seconds(), 0.0) + 1.0
    return None


def wait_on_rate_limit(
    send: Callable[..., Response],
    max_wait_seconds: float,
    sleep: Optional[Callable[[float], None]] = None,
) -> Callable[..., Response]:
    """Wraps `Session.send` so a 429 waits for the hourly window to reset, up to `max_wait_seconds` in total."""

    def send_with_rate_limit(request: Any, **kwargs: Any) -> Response:
        waited = 0.0
        while True:
            response = send(request, **kwargs)
            if response.status_code != 429:
                return response
            delay = seconds_until_reset(response)
            if delay is None or waited + delay > max_wait_seconds:
                return response
            logger.warning(f"Odds-API.io rate limit reached, waiting {delay:.0f}s for the window to reset")
            (sleep or time.sleep)(delay)
            waited += delay

    return send_with_rate_limit


def make_client(api_key: str, base_url: str, max_rate_limit_wait: float) -> RESTClient:
    """REST client that authenticates with the `apiKey` query parameter, retries 5xx and waits on 429."""
    session = Client(
        raise_for_status=False,
        status_codes=tuple(range(500, 600)),
    ).session
    session.send = wait_on_rate_limit(session.send, max_rate_limit_wait)  # type: ignore[method-assign]
    return RESTClient(
        base_url=base_url,
        auth=APIKeyAuth(name="apiKey", api_key=api_key, location="query"),
        session=session,
    )


def get_json(
    client: RESTClient,
    path: str,
    params: Optional[Dict[str, Any]] = None,
    skip_statuses: Sequence[int] = (),
) -> Any:
    """GETs `path` and returns the decoded JSON, `None` for a status in `skip_statuses`."""
    response = client.get(path, params={k: v for k, v in (params or {}).items() if v is not None})
    if response.status_code in skip_statuses:
        logger.info(f"Odds-API.io returned {response.status_code} for {path}, skipping")
        return None
    if response.status_code >= 400:
        try:
            message = response.json().get("error") or response.text
        except ValueError:
            message = response.text
        raise OddsApiError(response.status_code, path, str(message)[:500])
    return response.json()


def chunked(items: Sequence[Any], size: int) -> Iterator[List[Any]]:
    for start in range(0, len(items), size):
        yield list(items[start : start + size])


def join_param(values: Optional[Iterable[str]]) -> Optional[str]:
    if values is None:
        return None
    if isinstance(values, str):
        return values
    joined = ",".join(v for v in values if v)
    return joined or None


def ensure_utc(value: Any) -> datetime:
    """Parses an ISO 8601 string, date or datetime into an aware UTC datetime."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime):
        value = datetime(value.year, value.month, value.day)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def to_api_datetime(value: Any) -> str:
    return ensure_utc(value).strftime(API_DATETIME_FORMAT)


def date_windows(start: Any, end: Any, days: int) -> Iterator[Tuple[str, str]]:
    """Splits [start, end] into consecutive windows of at most `days` days, as API datetime strings."""
    current = ensure_utc(start)
    end_dt = ensure_utc(end)
    step = timedelta(days=days)
    while current < end_dt:
        window_end = min(current + step, end_dt)
        yield to_api_datetime(current), to_api_datetime(window_end)
        current = window_end


def flatten_event_odds(event: Dict[str, Any]) -> Iterator[TDataItem]:
    """Turns one odds response event into one row per event, bookmaker and market.

    The API keys `bookmakers`, `bookmakerIds` and `urls` by bookmaker name. Unpivoting them keeps the
    schema stable instead of adding a column per bookmaker.
    """
    event_id = event.get("id")
    bookmaker_ids = event.get("bookmakerIds") or {}
    urls = event.get("urls") or {}
    for bookmaker, markets in (event.get("bookmakers") or {}).items():
        for market in markets or []:
            row: Dict[str, Any] = {
                "event_id": event_id,
                "bookmaker": bookmaker,
                "market": market.get("name"),
                "updated_at": market.get("updatedAt"),
                "bookmaker_event_id": bookmaker_ids.get(bookmaker),
                "bookmaker_url": urls.get(bookmaker),
                "prices": market.get("odds") or [],
            }
            if market.get("basis"):
                row["basis"] = market["basis"]
            yield row
