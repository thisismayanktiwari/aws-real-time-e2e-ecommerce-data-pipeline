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


ROLE_ARN_PATTERN = re.compile(
    r"arn:aws(?:-[a-z0-9-]+)?:iam::\d{12}:role/[A-Za-z0-9+=,.@_/-]+\Z"
)
STAGING_TABLE = "redshift_events_load"


def copy_statement(silver_path: str, role_arn: str) -> str:
    validate_silver_path(silver_path)
    if not ROLE_ARN_PATTERN.fullmatch(role_arn):
        raise ValueError("REDSHIFT_COPY_ROLE_ARN must be a valid IAM role ARN")
    return (
        f"COPY {quote_identifier(STAGING_TABLE)} "
        f"FROM {sql_literal(silver_path)} "
        f"IAM_ROLE {sql_literal(role_arn)} "
        "FORMAT AS PARQUET"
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
    cursor.execute(
        f"""
        CREATE TEMP TABLE {quote_identifier(STAGING_TABLE)} (
            event_id       VARCHAR(64),
            event_time     TIMESTAMP,
            event_type     VARCHAR(32),
            product_id     BIGINT,
            category_id    BIGINT,
            category_code  VARCHAR(256),
            brand          VARCHAR(128),
            price          DECIMAL(18, 2),
            user_id        BIGINT,
            user_session   VARCHAR(128)
        )
        """
    )
    cursor.execute(copy_statement(silver_path, role_arn))
    cursor.execute(f"SELECT COUNT(*) FROM {quote_identifier(STAGING_TABLE)}")
    row_count = cursor.fetchone()[0]
    if row_count == 0:
        raise RuntimeError(
            f"No Silver events were loaded from {silver_path!r}; "
            "the existing Redshift table was not replaced"
        )
    connection.commit()

    cursor.execute("BEGIN")
    cursor.execute(f"DELETE FROM {target}")
    cursor.execute(
        f"""
        INSERT INTO {target} (
            event_id, event_time, event_type, product_id, category_id,
            category_code, brand, price, user_id, user_session, event_date
        )
        SELECT
            event_id, event_time, event_type, product_id, category_id,
            category_code, brand, price, user_id, user_session,
            CAST(event_time AS DATE)
        FROM {quote_identifier(STAGING_TABLE)}
        """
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
