import os
import re

from .config import (
    RedshiftSettings,
    connect,
    load_settings,
    quote_identifier,
    sql_literal,
    validate_silver_path,
)
from .sql_templates import load_sql_template


ROLE_ARN_PATTERN = re.compile(
    r"arn:aws(?:-[a-z0-9-]+)?:iam::\d{12}:role/[A-Za-z0-9+=,.@_/-]+\Z"
)
STAGING_TABLE = "redshift_events_load"


def copy_statement(silver_path: str, role_arn: str) -> str:
    validate_silver_path(silver_path)
    if not ROLE_ARN_PATTERN.fullmatch(role_arn):
        raise ValueError("REDSHIFT_COPY_ROLE_ARN must be a valid IAM role ARN")
    return load_sql_template(
        "copy_silver_events.sql",
        staging_table=quote_identifier(STAGING_TABLE),
        silver_path=sql_literal(silver_path),
        role_arn=sql_literal(role_arn),
    )


def load_tables(
    cursor,
    connection,
    settings: RedshiftSettings,
    silver_path: str,
    role_arn: str,
) -> int:
    target = (
        f"{quote_identifier(settings.schema)}."
        f"{quote_identifier(settings.table)}"
    )
    staging_table = quote_identifier(STAGING_TABLE)
    cursor.execute(
        load_sql_template(
            "create_staging_table.sql", staging_table=staging_table
        )
    )
    cursor.execute(copy_statement(silver_path, role_arn))
    cursor.execute(
        load_sql_template(
            "count_staged_events.sql", staging_table=staging_table
        )
    )
    row_count = cursor.fetchone()[0]
    if row_count == 0:
        raise RuntimeError(
            f"No Silver events were loaded from {silver_path!r}; "
            "the existing Redshift table was not replaced"
        )
    connection.commit()

    cursor.execute(load_sql_template("begin_transaction.sql"))
    cursor.execute(
        load_sql_template("delete_events.sql", target_table=target)
    )
    cursor.execute(
        load_sql_template(
            "insert_events.sql",
            target_table=target,
            staging_table=staging_table,
        )
    )
    connection.commit()
    return row_count


def main() -> None:
    settings = load_settings()
    silver_path = os.getenv("SILVER_S3_PATH", "")
    role_arn = os.getenv("REDSHIFT_COPY_ROLE_ARN", "")
    if not silver_path:
        raise ValueError("Set SILVER_S3_PATH in .env or the environment")
    if not role_arn:
        raise ValueError("Set REDSHIFT_COPY_ROLE_ARN in .env or the environment")
    validate_silver_path(silver_path)

    connection = connect(settings)
    try:
        cursor = connection.cursor()
        try:
            loaded_count = load_tables(
                cursor, connection, settings, silver_path, role_arn
            )
        except Exception:
            connection.rollback()
            raise
        finally:
            cursor.close()
    finally:
        connection.close()
    print(
        f"Loaded {loaded_count} Silver events into "
        f"{settings.schema}.{settings.table}"
    )


if __name__ == "__main__":
    main()
