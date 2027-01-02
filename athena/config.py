import os
import re
from dataclasses import dataclass
from urllib.parse import urlsplit

from kinesis_firehose.env_config import load_env_file


IDENTIFIER_PATTERN = re.compile(r"[a-z][a-z0-9_]*\Z")


@dataclass(frozen=True)
class AthenaSettings:
    region: str
    database: str
    table: str
    workgroup: str
    silver_path: str
    output_path: str


def validate_identifier(value: str, setting_name: str) -> str:
    if not IDENTIFIER_PATTERN.fullmatch(value):
        raise ValueError(
            f"{setting_name} must be a lowercase Athena identifier "
            "containing only letters, digits, and underscores"
        )
    return value


def validate_s3_path(path: str, setting_name: str) -> None:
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
            f"{setting_name} must be an S3 URI with a non-empty prefix, "
            "for example s3://bucket/path/"
        )


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def validate_paths_do_not_overlap(silver_path: str, output_path: str) -> None:
    silver = urlsplit(silver_path)
    output = urlsplit(output_path)
    silver_prefix = silver.path.rstrip("/")
    output_prefix = output.path.rstrip("/")
    if silver.netloc == output.netloc and (
        silver_prefix == output_prefix
        or silver_prefix.startswith(output_prefix + "/")
        or output_prefix.startswith(silver_prefix + "/")
    ):
        raise ValueError(
            "ATHENA_OUTPUT_S3_PATH and SILVER_S3_PATH must not overlap"
        )


def load_settings() -> AthenaSettings:
    load_env_file()
    region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
    if not region:
        raise ValueError("Set AWS_REGION or AWS_DEFAULT_REGION in .env")

    database = validate_identifier(
        os.getenv("ATHENA_DATABASE", "ecommerce_analytics"),
        "ATHENA_DATABASE",
    )
    table = validate_identifier(
        os.getenv("ATHENA_TABLE", "silver_events"),
        "ATHENA_TABLE",
    )
    workgroup = os.getenv("ATHENA_WORKGROUP", "primary")
    if not workgroup:
        raise ValueError("ATHENA_WORKGROUP must not be empty")

    silver_path = os.getenv("SILVER_S3_PATH", "")
    output_path = os.getenv("ATHENA_OUTPUT_S3_PATH", "")
    validate_s3_path(silver_path, "SILVER_S3_PATH")
    validate_s3_path(output_path, "ATHENA_OUTPUT_S3_PATH")
    validate_paths_do_not_overlap(silver_path, output_path)

    return AthenaSettings(
        region=region,
        database=database,
        table=table,
        workgroup=workgroup,
        silver_path=silver_path,
        output_path=output_path,
    )
