import os
import re
from dataclasses import dataclass
from urllib.parse import urlsplit

from kinesis_firehose.env_config import load_env_file


IDENTIFIER_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


@dataclass(frozen=True)
class RedshiftSettings:
    host: str
    port: int
    database: str
    user: str
    password: str
    schema: str
    table: str


def quote_identifier(identifier: str) -> str:
    if not IDENTIFIER_PATTERN.fullmatch(identifier):
        raise ValueError(f"Invalid Redshift identifier: {identifier!r}")
    return f'"{identifier}"'


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def load_settings() -> RedshiftSettings:
    load_env_file()
    required = {
        "REDSHIFT_HOST": os.getenv("REDSHIFT_HOST"),
        "REDSHIFT_DATABASE": os.getenv("REDSHIFT_DATABASE"),
        "REDSHIFT_USER": os.getenv("REDSHIFT_USER"),
        "REDSHIFT_PASSWORD": os.getenv("REDSHIFT_PASSWORD"),
    }
    missing = [name for name, value in required.items() if not value]
    if missing:
        raise ValueError(
            "Set the following variables in .env or the environment: "
            + ", ".join(missing)
        )

    try:
        port = int(os.getenv("REDSHIFT_PORT", "5439"))
    except ValueError as error:
        raise ValueError("REDSHIFT_PORT must be an integer") from error
    if not 1 <= port <= 65535:
        raise ValueError("REDSHIFT_PORT must be between 1 and 65535")

    schema = os.getenv("REDSHIFT_SCHEMA", "analytics")
    table = os.getenv("REDSHIFT_TABLE", "events")
    quote_identifier(schema)
    quote_identifier(table)

    return RedshiftSettings(
        host=required["REDSHIFT_HOST"] or "",
        port=port,
        database=required["REDSHIFT_DATABASE"] or "",
        user=required["REDSHIFT_USER"] or "",
        password=required["REDSHIFT_PASSWORD"] or "",
        schema=schema,
        table=table,
    )


def connect(settings: RedshiftSettings):
    try:
        import redshift_connector
    except ImportError as error:
        raise RuntimeError(
            "redshift-connector is required; install it with "
            "'python -m pip install redshift-connector'"
        ) from error

    return redshift_connector.connect(
        host=settings.host,
        port=settings.port,
        database=settings.database,
        user=settings.user,
        password=settings.password,
        ssl=True,
    )


def validate_silver_path(path: str) -> None:
    parsed = urlsplit(path)
    if (
        parsed.scheme != "s3"
        or not parsed.netloc
        or not parsed.path.strip("/")
        or parsed.query
        or parsed.fragment
        or any(character.isspace() for character in path)
    ):
        raise ValueError(
            "SILVER_S3_PATH must be an S3 URI with a non-empty prefix, "
            "for example s3://bucket/silver/events/"
        )
