from .config import RedshiftSettings, connect, load_settings, quote_identifier


def create_tables(cursor, schema: str, table: str) -> None:
    schema_name = quote_identifier(schema)
    table_name = quote_identifier(table)
    cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
    cursor.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {schema_name}.{table_name} (
            event_id       VARCHAR(64) NOT NULL,
            event_time     TIMESTAMP NOT NULL,
            event_type     VARCHAR(32) NOT NULL,
            product_id     BIGINT NOT NULL,
            category_id    BIGINT NOT NULL,
            category_code  VARCHAR(256),
            brand          VARCHAR(128),
            price          DECIMAL(18, 2) NOT NULL,
            user_id        BIGINT NOT NULL,
            user_session   VARCHAR(128),
            event_date     DATE NOT NULL
        )
        DISTSTYLE AUTO
        SORTKEY (event_date, event_time)
        """
    )


def main() -> None:
    settings: RedshiftSettings = load_settings()
    connection = connect(settings)
    try:
        cursor = connection.cursor()
        try:
            create_tables(cursor, settings.schema, settings.table)
            connection.commit()
        finally:
            cursor.close()
    finally:
        connection.close()
    print(
        f"Created Redshift table "
        f"{settings.schema}.{settings.table} (if it did not already exist)"
    )


if __name__ == "__main__":
    main()
