# Odds-API.io

[Odds-API.io](https://odds-api.io) is a sports odds data API: pre-match and live odds from 500+ bookmakers
across 37 sports, with events, leagues, scores and historical closing odds. This
[dlt](https://dlthub.com) source loads that data into any dlt destination (DuckDB, BigQuery, Snowflake,
Postgres, Databricks, files and more).

## Resources

| Resource | Endpoint | Write disposition | Primary key | Notes |
|---|---|---|---|---|
| `sports` | `GET /sports` | replace | `slug` | All sports |
| `bookmakers` | `GET /bookmakers` | replace | `name` | Bookmakers with feed status (`ok`, `degraded`, `down`) |
| `leagues` | `GET /leagues` | replace | `sport`, `slug` | Leagues of the configured sports |
| `events` | `GET /events` | merge | `id` | Upcoming and live events, paged with `limit`/`skip` |
| `odds` | `GET /odds/multi` | merge | `event_id`, `bookmaker`, `market` | Current odds of the loaded events, 10 events per request |
| `historical_events` | `GET /historical/events` | merge | `id` | Finished events, incremental on `date`, 30-day windows |
| `historical_odds` | `GET /historical/odds` | merge | `event_id`, `bookmaker`, `market` | Closing odds of each finished event |

The API returns odds keyed by bookmaker name. The source unpivots them into one `odds` row per event,
bookmaker and market, with the prices in the nested `odds__prices` table, so the schema does not grow a
column per bookmaker.

`historical_events` and `historical_odds` need `leagues` and are not selected without it.

## Setup

1. Get an API key at [odds-api.io](https://odds-api.io).
2. Add it to `.dlt/secrets.toml`:

   ```toml
   [sources.odds_api_io]
   api_key = "your_api_key"
   ```

3. Configure what to load in `.dlt/config.toml` or as arguments:

   ```toml
   [sources.odds_api_io]
   sports = ["football", "basketball"]
   leagues = ["england-premier-league", "spain-laliga"]
   bookmakers = ["Bet365", "SingBet"]
   markets = ["ML", "Totals", "Spread"]
   ```

   Without `bookmakers` the source uses the bookmakers selected on your API key.

## Usage

```python
import dlt
from odds_api_io import odds_api_io_source

pipeline = dlt.pipeline(pipeline_name="odds_api_io", destination="duckdb", dataset_name="odds_api_io_data")

source = odds_api_io_source(
    sports=["football"],
    leagues=["england-premier-league"],
    bookmakers=["Bet365", "SingBet"],
    markets=["ML", "Totals"],
)
pipeline.run(source.with_resources("events", "odds"))
```

Closing odds load incrementally: the first run starts at `historical_start_date` (default 7 days ago), later
runs continue from the latest loaded event date, re-reading the last 2 days so late results are merged in.

```python
source = odds_api_io_source(
    sports=["football"],
    leagues=["england-premier-league"],
    bookmakers=["Bet365"],
    historical_start_date="2026-08-01",
)
pipeline.run(source.with_resources("historical_events", "historical_odds"))
```

## Rate limits

Odds-API.io limits requests per hour and reports the window in the `X-RateLimit-Limit`,
`X-RateLimit-Remaining` and `X-RateLimit-Reset` headers. On a `429` the source waits until
`X-RateLimit-Reset` (or `Retry-After`) and retries, up to `max_rate_limit_wait` seconds in total
(default 3600). Server errors are retried with exponential backoff by the dlt HTTP client.

To keep request counts low, `odds` asks for 10 events per request (`/odds/multi` counts as one request),
`events` pages up to 5000 events per request, and `leagues` is fetched once per sport and reused.
