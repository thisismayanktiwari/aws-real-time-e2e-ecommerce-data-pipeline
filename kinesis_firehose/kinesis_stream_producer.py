import argparse
import json
import os
from pathlib import Path
import sys
from typing import Protocol


REPOSITORY_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPOSITORY_ROOT))

from kinesis_firehose.env_config import load_env_file  # noqa: E402
from stream_producer.event_replay import (  # noqa: E402
    DEFAULT_INPUT,
    load_events,
    positive_float,
    positive_int,
    replay_events,
)


class KinesisClient(Protocol):
    def put_record(
        self, *, StreamName: str, Data: bytes, PartitionKey: str
    ) -> object: ...


def put_event(
    client: KinesisClient, stream_name: str, event: dict[str, object]
) -> None:
    partition_key = str(event.get("user_session") or event.get("user_id") or "simulator")
    event_data = json.dumps(event, ensure_ascii=False, separators=(",", ":"))
    client.put_record(
        StreamName=stream_name,
        Data=event_data.encode("utf-8"),
        PartitionKey=partition_key,
    )


def main() -> None:
    load_env_file()
    parser = argparse.ArgumentParser(
        description="Replay sample events into an AWS Kinesis Data Stream."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=DEFAULT_INPUT,
        help=f"JSONL event file (default: {DEFAULT_INPUT})",
    )
    parser.add_argument(
        "--speed",
        type=positive_float,
        default=1.0,
        metavar="FACTOR",
        help=(
            "historical time elapsed per real second; 3600 means one historical "
            "hour per second (default: 1)"
        ),
    )
    parser.add_argument(
        "--max-events",
        type=positive_int,
        help="stop after replaying this many events",
    )
    parser.add_argument(
        "--stream-name",
        default=os.getenv("KINESIS_STREAM_NAME"),
        help="target AWS Kinesis Data Stream (default: KINESIS_STREAM_NAME)",
    )
    parser.add_argument(
        "--region",
        default=os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION"),
        help="AWS region for Kinesis (uses the AWS SDK default if omitted)",
    )
    args = parser.parse_args()
    if not args.stream_name:
        parser.error("set KINESIS_STREAM_NAME in .env or pass --stream-name")

    try:
        import boto3
    except ImportError:
        parser.error(
            "boto3 is required for Kinesis output; install it with "
            "'python -m pip install boto3'"
        )

    events = load_events(args.input)
    client = boto3.client("kinesis", region_name=args.region)
    print(
        f"Replaying {min(len(events), args.max_events or len(events))} events "
        f"to Kinesis stream {args.stream_name} at {args.speed:g}x historical time",
        file=sys.stderr,
    )
    sent_count = replay_events(
        events,
        speed=args.speed,
        event_sink=lambda event: put_event(client, args.stream_name, event),
        max_events=args.max_events,
    )
    print(f"Replayed {sent_count} events", file=sys.stderr)


if __name__ == "__main__":
    main()
