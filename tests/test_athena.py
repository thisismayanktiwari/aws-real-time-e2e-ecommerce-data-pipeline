from datetime import date

import pytest

from athena.config import (
    AthenaSettings,
    sql_literal,
    validate_paths_do_not_overlap,
)
from athena.run_queries import build_analytical_query
from athena.sql_templates import load_sql_template


@pytest.fixture
def athena_settings():
    return AthenaSettings(
        region="us-east-1",
        database="ecommerce_analytics",
        table="silver_events",
        workgroup="primary",
        silver_path="s3://data-lake/silver/events/",
        output_path="s3://data-lake/athena-results/",
    )


def test_external_table_schema_matches_silver_parquet(athena_settings):
    statement = load_sql_template(
        "create_table.sql",
        database=athena_settings.database,
        table=athena_settings.table,
        silver_path=sql_literal(athena_settings.silver_path),
    )

    assert "PARTITIONED BY (event_date date)" in statement
    assert "price          decimal(18, 2)" in statement
    assert "LOCATION 's3://data-lake/silver/events/'" in statement
    assert "event_date date," not in statement


def test_analytics_queries_filter_partition_dates_and_purchase_events(
    athena_settings,
):
    statement = build_analytical_query(
        athena_settings,
        "daily_revenue",
        start_date=date(2020, 4, 1),
        end_date=date(2020, 4, 30),
    )

    assert "event_date >= DATE '2020-04-01'" in statement
    assert "event_date <= DATE '2020-04-30'" in statement
    assert "event_type = 'purchase'" in statement
    assert "SUM(price) AS revenue" in statement


def test_athena_results_prefix_must_not_overlap_silver():
    with pytest.raises(ValueError, match="must not overlap"):
        validate_paths_do_not_overlap(
            "s3://data-lake/silver/events/",
            "s3://data-lake/silver/events/results/",
        )


def test_sql_literal_escapes_single_quotes():
    assert sql_literal("s3://data-lake/customer's-data/") == (
        "'s3://data-lake/customer''s-data/'"
    )
