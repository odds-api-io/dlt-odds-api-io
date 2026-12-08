import dlt
from odds_api_io import odds_api_io_source


def load_reference_data() -> None:
    """Loads sports, bookmakers and the leagues of a few sports."""
    pipeline = dlt.pipeline(
        pipeline_name="odds_api_io_reference",
        destination="duckdb",
        dataset_name="odds_api_io_data",
    )
    source = odds_api_io_source(sports=["football", "basketball", "tennis"])
    load_info = pipeline.run(source.with_resources("sports", "bookmakers", "leagues"))
    print(load_info)


def load_upcoming_odds() -> None:
    """Loads upcoming Premier League events and their current odds from two bookmakers."""
    pipeline = dlt.pipeline(
        pipeline_name="odds_api_io_odds",
        destination="duckdb",
        dataset_name="odds_api_io_data",
    )
    source = odds_api_io_source(
        sports=["football"],
        leagues=["england-premier-league"],
        bookmakers=["Bet365", "SingBet"],
        markets=["ML", "Totals", "Spread"],
    )
    load_info = pipeline.run(source.with_resources("events", "odds"))
    print(load_info)


def load_closing_odds() -> None:
    """Loads finished events and their closing odds incrementally: each run continues where the last one ended."""
    pipeline = dlt.pipeline(
        pipeline_name="odds_api_io_history",
        destination="duckdb",
        dataset_name="odds_api_io_data",
    )
    source = odds_api_io_source(
        sports=["football"],
        leagues=["england-premier-league", "spain-laliga"],
        bookmakers=["Bet365", "SingBet"],
        markets=["ML", "Totals"],
        historical_start_date="2026-08-01",
    )
    load_info = pipeline.run(source.with_resources("historical_events", "historical_odds"))
    print(load_info)


if __name__ == "__main__":
    load_reference_data()
    load_upcoming_odds()
    load_closing_odds()
