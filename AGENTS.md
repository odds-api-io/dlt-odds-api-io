# Odds-API.io dlt source: context for coding agents

This repository holds a dlt source for the Odds-API.io sports odds data API. Use this file when you build or
extend a dlt pipeline for Odds-API.io.

## API facts

- Base URL: `https://api.odds-api.io/v3`
- Auth: query parameter `apiKey`. Read it from `dlt.secrets` (`sources.odds_api_io.api_key`), never hardcode it,
  never print it. `/sports`, `/bookmakers` and `/markets` work without a key.
- OpenAPI spec: https://docs.odds-api.io/api-reference/openapi.json. Docs: https://docs.odds-api.io
- Errors are JSON `{"error": "..."}` with status 400, 401, 403, 404 or 429.
- Rate limit: requests per hour per key. Headers `X-RateLimit-Limit`, `X-RateLimit-Remaining`,
  `X-RateLimit-Reset` (RFC 3339 time the window resets). A 429 means wait until the reset time.
- Datetimes are RFC 3339 in UTC, e.g. `2026-12-08T15:00:00Z`. Prices are decimal odds as strings.

## Endpoints used by the source

| Endpoint | Required params | Shape |
|---|---|---|
| `GET /sports` | none | `[{name, slug}]` |
| `GET /bookmakers` | none | `[{name, active, createdAt, status, reason, features}]` |
| `GET /bookmakers/selected` | `apiKey` | `{bookmakers: [names], count}` |
| `GET /leagues` | `sport` (`all=true` adds leagues without events) | `[{name, slug, eventsCount}]` |
| `GET /events` | `sport`; optional `league`, `status`, `from`, `to`, `limit` (max 5000), `skip` | `[{id, home, away, date, status, sport, league, scores}]` |
| `GET /odds/multi` | `eventIds` (max 10), `bookmakers` (max 30); optional `markets` | `[{id, ..., bookmakers: {name: [{name, updatedAt, odds: [...]}]}, bookmakerIds, urls}]` |
| `GET /historical/events` | `sport`, `league`, `from`, `to` (max 31 days apart) | same as `/events` |
| `GET /historical/odds` | `eventId`, `bookmakers` (max 30); optional `markets` | one event object as in `/odds/multi`, closing odds |

Other endpoints you can add as resources: `/events/live`, `/events/{id}`, `/participants`, `/markets?sport=`,
`/odds/movements`, `/odds/updated` (delta since a unix timestamp at most 90 seconds old),
`/historical/closing-lines` (closing odds for whole leagues in one call, `limit` max 100 with `skip`),
`/outrights`, `/outrights/odds`, `/settlements`.

## Market names

Common names: `ML` (1X2 or moneyline), `Totals`, `Spread`, `Asian Handicap`, `Both Teams To Score`,
`Double Chance`, plus period variants such as `ML HT` and `Totals HT`. List the names for a sport with
`GET /markets?sport=football`. The fields inside `odds` depend on the market: `home`/`draw`/`away`,
`hdp` with `over`/`under` or `home`/`away`, or `label` for player and correct-score style markets.

## Conventions in this repo

- Source code: `sources/odds_api_io/`, example pipeline: `sources/odds_api_io_pipeline.py`.
- HTTP goes through `helpers.make_client`, a dlt `RESTClient` that retries 5xx and waits on 429.
- Bookmaker-keyed objects are unpivoted by `helpers.flatten_event_odds` into rows keyed by
  (`event_id`, `bookmaker`, `market`). Keep new odds resources on that shape.
- Tests: `uv run pytest`. Mock the API with `requests_mock`. Tests that call the live API must skip
  when `SOURCES__ODDS_API_IO__API_KEY` is not set.
