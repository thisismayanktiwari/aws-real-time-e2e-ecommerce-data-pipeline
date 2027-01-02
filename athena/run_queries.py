import argparse
from datetime import date
import json
from typing import Optional

from .client import create_client, execute_query, fetch_query_rows
from .config import AthenaSettings, load_settings
from .sql_templates import load_sql_template


def build_analytical_query(
    settings: AthenaSettings,
    query_name: str,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
) -> str:
    date_filters = []
    if start_date:
        date_filters.append(f"event_date >= DATE '{start_date.isoformat()}'")
    if end_date:
        date_filters.append(f"event_date <= DATE '{end_date.isoformat()}'")
    query_files = {
        "daily_events": "daily_events.sql",
        "daily_revenue": "daily_revenue.sql",
        "top_products": "top_products.sql",
    }
    try:
        filename = query_files[query_name]
    except KeyError as error:
        raise ValueError(f"Unknown analytical query: {query_name}") from error
    return load_sql_template(
        f"queries/{filename}",
        database=settings.database,
        table=settings.table,
        event_date_filter=" AND ".join(date_filters) or "TRUE",
    )


def parse_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            f"{value!r} is not a valid YYYY-MM-DD date"
        ) from error


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run an analytical query directly on Silver Parquet in S3."
    )
    parser.add_argument(
        "query",
        choices=("daily_events", "daily_revenue", "top_products"),
        help="Predefined analytical query to run",
    )
    parser.add_argument("--from-date", type=parse_date)
    parser.add_argument("--to-date", type=parse_date)
    args = parser.parse_args()
    if args.from_date and args.to_date and args.from_date > args.to_date:
        parser.error("--from-date must be on or before --to-date")

    settings = load_settings()
    client = create_client(settings)
    query = build_analytical_query(
        settings,
        args.query,
        start_date=args.from_date,
        end_date=args.to_date,
    )
    execution_id = execute_query(
        client, settings, query, database=settings.database
    )
    rows = fetch_query_rows(client, execution_id)
    print(json.dumps(rows, indent=2))


if __name__ == "__main__":
    main()
