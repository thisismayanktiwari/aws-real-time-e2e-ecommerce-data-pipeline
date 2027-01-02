import pytest

from redshift.config import (
    RedshiftSettings,
    quote_identifier,
    validate_silver_path,
)
from redshift.create_tables import create_tables
from redshift.load_tables import copy_statement, load_tables


def test_create_tables_uses_quoted_configured_identifiers():
    class Cursor:
        def __init__(self):
            self.statements = []

        def execute(self, statement):
            self.statements.append(statement)

    cursor = Cursor()
    create_tables(cursor, "ecommerce_analytics", "customer_events")

    assert cursor.statements[0] == (
        'CREATE SCHEMA IF NOT EXISTS "ecommerce_analytics";'
    )
    assert '"ecommerce_analytics"."customer_events"' in cursor.statements[1]
    assert "SORTKEY (event_date, event_time)" in cursor.statements[1]


def test_identifier_rejects_sql_fragments():
    with pytest.raises(ValueError, match="Invalid Redshift identifier"):
        quote_identifier("events; DROP TABLE users")


def test_copy_statement_targets_parquet_snapshot_with_iam_role():
    statement = copy_statement(
        "s3://data-lake/silver/events/",
        "arn:aws:iam::123456789012:role/redshift-silver-read",
    )

    assert " ".join(statement.split()) == (
        'COPY "redshift_events_load" FROM \'s3://data-lake/silver/events/\' '
        "IAM_ROLE 'arn:aws:iam::123456789012:role/redshift-silver-read' "
        "FORMAT AS PARQUET;"
    )


@pytest.mark.parametrize(
    "path",
    [
        "",
        "s3://bucket/",
        "https://bucket/silver/events/",
        "s3://bucket/silver/events/?recursive=true",
    ],
)
def test_validate_silver_path_rejects_invalid_locations(path):
    with pytest.raises(ValueError, match="SILVER_S3_PATH"):
        validate_silver_path(path)


def test_load_tables_preserves_target_when_silver_snapshot_is_empty():
    class Cursor:
        def __init__(self):
            self.statements = []

        def execute(self, statement):
            self.statements.append(statement)

        def fetchone(self):
            return (0,)

    class Connection:
        commits = 0

        def commit(self):
            self.commits += 1

    settings = RedshiftSettings(
        host="endpoint",
        port=5439,
        database="dev",
        user="user",
        password="secret",
        schema="analytics",
        table="events",
    )
    cursor = Cursor()
    connection = Connection()

    with pytest.raises(RuntimeError, match="existing Redshift table was not replaced"):
        load_tables(
            cursor,
            connection,
            settings,
            "s3://data-lake/silver/events/",
            "arn:aws:iam::123456789012:role/redshift-silver-read",
        )

    assert connection.commits == 0
    assert not any(statement.startswith("DELETE") for statement in cursor.statements)
