from .client import execute_query
from .config import AthenaSettings, sql_literal
from .sql_templates import load_sql_template


def setup_catalog(client, settings: AthenaSettings) -> None:
    execute_query(
        client,
        settings,
        load_sql_template("create_database.sql", database=settings.database),
    )
    execute_query(
        client,
        settings,
        load_sql_template(
            "create_table.sql",
            database=settings.database,
            table=settings.table,
            silver_path=sql_literal(settings.silver_path),
        ),
        database=settings.database,
    )
    execute_query(
        client,
        settings,
        load_sql_template(
            "update_table_location.sql",
            database=settings.database,
            table=settings.table,
            silver_path=sql_literal(settings.silver_path),
        ),
        database=settings.database,
    )
    execute_query(
        client,
        settings,
        load_sql_template(
            "repair_partitions.sql",
            database=settings.database,
            table=settings.table,
        ),
        database=settings.database,
    )
