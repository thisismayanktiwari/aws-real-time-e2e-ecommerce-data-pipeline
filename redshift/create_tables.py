from .config import RedshiftSettings, connect, load_settings, quote_identifier
from .sql_templates import load_sql_template


def create_tables(cursor, schema: str, table: str) -> None:
    schema_name = quote_identifier(schema)
    target_table = f"{schema_name}.{quote_identifier(table)}"
    cursor.execute(
        load_sql_template("create_schema.sql", schema=schema_name)
    )
    cursor.execute(
        load_sql_template(
            "create_events_table.sql", target_table=target_table
        )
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
