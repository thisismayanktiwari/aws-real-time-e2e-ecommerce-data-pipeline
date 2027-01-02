import argparse
import os
from pathlib import Path
import sys
import time
from typing import Protocol

REPOSITORY_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPOSITORY_ROOT))

from kinesis_firehose.env_config import load_env_file  # noqa: E402


DEFAULT_S3_PREFIX = "bronze/raw/"
BUFFER_SIZE_MIB = 5
BUFFER_INTERVAL_SECONDS = 60
DELIVERY_TIMEOUT_SECONDS = 300
POLL_INTERVAL_SECONDS = 5


class FirehoseClient(Protocol):
    def create_delivery_stream(self, **kwargs: object) -> dict[str, object]: ...

    def describe_delivery_stream(
        self, *, DeliveryStreamName: str
    ) -> dict[str, object]: ...


def build_delivery_stream_request(
    delivery_stream_name: str,
    kinesis_stream_arn: str,
    s3_bucket_arn: str,
    role_arn: str,
    s3_prefix: str = DEFAULT_S3_PREFIX,
) -> dict[str, object]:
    prefix = s3_prefix.strip("/")
    if not prefix:
        raise ValueError("S3 prefix must contain a folder name")
    timestamp_partitions = (
        "!{timestamp:yyyy}/!{timestamp:MM}/"
        "!{timestamp:dd}/!{timestamp:HH}/"
    )
    return {
        "DeliveryStreamName": delivery_stream_name,
        "DeliveryStreamType": "KinesisStreamAsSource",
        "KinesisStreamSourceConfiguration": {
            "KinesisStreamARN": kinesis_stream_arn,
            "RoleARN": role_arn,
        },
        "ExtendedS3DestinationConfiguration": {
            "RoleARN": role_arn,
            "BucketARN": s3_bucket_arn,
            "Prefix": f"{prefix}/{timestamp_partitions}",
            "ErrorOutputPrefix": (
                f"{prefix}/errors/!{{firehose:error-output-type}}/"
                f"{timestamp_partitions}"
            ),
            "BufferingHints": {
                "SizeInMBs": BUFFER_SIZE_MIB,
                "IntervalInSeconds": BUFFER_INTERVAL_SECONDS,
            },
            "CompressionFormat": "GZIP",
        },
    }


def wait_until_active(
    client: FirehoseClient,
    delivery_stream_name: str,
    timeout_seconds: int = DELIVERY_TIMEOUT_SECONDS,
) -> None:
    deadline = time.monotonic() + timeout_seconds
    while True:
        response = client.describe_delivery_stream(
            DeliveryStreamName=delivery_stream_name
        )
        description = response["DeliveryStreamDescription"]
        status = description["DeliveryStreamStatus"]
        if status == "ACTIVE":
            return
        if status == "CREATE_FAILED":
            failure = description.get("FailureDescription", {})
            raise RuntimeError(
                f"Firehose delivery stream creation failed: "
                f"{failure.get('Details', 'no failure details provided')}"
            )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(
                f"Timed out waiting for Firehose delivery stream "
                f"{delivery_stream_name!r} to become active"
            )
        time.sleep(min(POLL_INTERVAL_SECONDS, remaining))


def create_delivery_stream(
    client: FirehoseClient,
    delivery_stream_name: str,
    kinesis_stream_arn: str,
    s3_bucket_arn: str,
    role_arn: str,
    s3_prefix: str = DEFAULT_S3_PREFIX,
) -> str:
    response = client.create_delivery_stream(
        **build_delivery_stream_request(
            delivery_stream_name,
            kinesis_stream_arn,
            s3_bucket_arn,
            role_arn,
            s3_prefix,
        )
    )
    wait_until_active(client, delivery_stream_name)
    return str(response["DeliveryStreamARN"])


def main() -> None:
    load_env_file()
    parser = argparse.ArgumentParser(
        description=(
            "Configure Amazon Data Firehose to read a Kinesis stream and deliver "
            "raw records to an S3 bronze prefix."
        )
    )
    parser.add_argument(
        "--delivery-stream-name",
        default=os.getenv("FIREHOSE_DELIVERY_STREAM_NAME"),
    )
    parser.add_argument(
        "--kinesis-stream-arn", default=os.getenv("KINESIS_STREAM_ARN")
    )
    parser.add_argument("--s3-bucket-arn", default=os.getenv("S3_BUCKET_ARN"))
    parser.add_argument(
        "--role-arn",
        default=os.getenv("FIREHOSE_ROLE_ARN"),
        help=(
            "IAM role trusted by Firehose with permission to read the Kinesis "
            "stream and write to the S3 bucket (default: FIREHOSE_ROLE_ARN)"
        ),
    )
    parser.add_argument(
        "--s3-prefix",
        default=os.getenv("S3_PREFIX", DEFAULT_S3_PREFIX),
        help=f"S3 object prefix (default: S3_PREFIX or {DEFAULT_S3_PREFIX})",
    )
    parser.add_argument(
        "--region",
        default=os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION"),
        help="AWS region (uses the AWS SDK default if omitted)",
    )
    args = parser.parse_args()
    required_settings = {
        "--delivery-stream-name": args.delivery_stream_name,
        "--kinesis-stream-arn": args.kinesis_stream_arn,
        "--s3-bucket-arn": args.s3_bucket_arn,
        "--role-arn": args.role_arn,
    }
    missing_settings = [
        option for option, value in required_settings.items() if not value
    ]
    if missing_settings:
        parser.error(
            "set the corresponding values in .env or pass "
            + ", ".join(missing_settings)
        )

    try:
        import boto3
    except ImportError:
        parser.error(
            "boto3 is required to configure Firehose; install it with "
            "'python -m pip install boto3'"
        )

    client = boto3.client("firehose", region_name=args.region)
    arn = create_delivery_stream(
        client,
        args.delivery_stream_name,
        args.kinesis_stream_arn,
        args.s3_bucket_arn,
        args.role_arn,
        args.s3_prefix,
    )
    print(f"Firehose delivery stream is active: {arn}")


if __name__ == "__main__":
    main()
