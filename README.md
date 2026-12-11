# dlt source for Odds-API.io

A [dlt](https://dlthub.com) source for the [Odds-API.io](https://odds-api.io) REST API. It loads sports odds
data (sports, leagues, bookmakers, events, current odds and historical closing odds from 500+ bookmakers)
into DuckDB, BigQuery, Snowflake, Postgres, Databricks, files or any other dlt destination.

- Current odds for upcoming and live events, 10 events per request
- Historical events and closing odds, loaded incrementally
- One row per event, bookmaker and market, with a stable schema
- Waits for the hourly rate limit window instead of failing

## Quick start

```sh
pip install "dlt[duckdb]"
dlt init odds_api_io duckdb --location https://github.com/odds-api-io/dlt-odds-api-io
```

This copies the source into `odds_api_io/`, an example `odds_api_io_pipeline.py` and `.dlt/` config files.
Put your API key from [odds-api.io](https://odds-api.io) in `.dlt/secrets.toml`:

```toml
[sources.odds_api_io]
api_key = "your_api_key"
```

Then run:

```sh
python odds_api_io_pipeline.py
dlt pipeline odds_api_io_odds show
```

See [sources/odds_api_io/README.md](sources/odds_api_io/README.md) for resources, configuration, incremental
loading and rate limits. [AGENTS.md](AGENTS.md) gives coding agents (Claude Code, Cursor, Codex, Copilot)
the API context they need to extend the pipeline.

## Example queries

```sql
-- latest price per bookmaker for each Premier League event
SELECT e.home, e.away, e.date, o.bookmaker, p.home AS home_price, p.draw AS draw_price, p.away AS away_price
FROM odds_api_io_data.events e
JOIN odds_api_io_data.odds o ON o.event_id = e.id AND o.market = 'ML'
JOIN odds_api_io_data.odds__prices p ON p._dlt_parent_id = o._dlt_id
WHERE e.league__slug = 'england-premier-league'
ORDER BY e.date, o.bookmaker;
```

## Development

```sh
uv sync
uv run pytest
```

Tests run offline against a mocked API. Tests against the live API run when
`SOURCES__ODDS_API_IO__API_KEY` is set and are skipped otherwise.

## License

Apache 2.0

Odds-API.io is an independent data service, not affiliated with, endorsed or sponsored by any bookmaker. Bookmaker names identify the source of the prices and belong to their owners.
