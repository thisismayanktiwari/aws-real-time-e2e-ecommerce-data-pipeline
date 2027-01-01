import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sys
import time
from typing import Optional, Protocol, TextIO


DEFAULT_INPUT = (
    Path(__file__).resolve().parent.parent
    / "sample_data"
    / "2020-Apr-sample-25000.jsonl"
)
EVENT_TIME_FORMAT = "%Y-%m-%d %H:%M:%S UTC"


class KinesisClient(Protocol):
    def put_record(
        self, *, StreamName: str, Data: bytes, PartitionKey: str
    ) -> object: ...


def positive_float(value: str) -> float:
    try:
        number = float(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be a number greater than zero") from error
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("must be a finite number greater than zero")
    return number


def positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("must be an integer greater than zero") from error
    if number <= 0:
        raise argparse.ArgumentTypeError("must be an integer greater than zero")
    return number


def load_events(input_path: Path) -> list[tuple[datetime, dict[str, object]]]:
    events = []
    with input_path.open("r", encoding="utf-8") as jsonl_file:
        for line_number, line in enumerate(jsonl_file, start=1):
            if not line.strip():
                continue
            try:
                event = json.loads(line)
                if not isinstance(event, dict):
                    raise ValueError("event must be a JSON object")
                event_time = event.get("event_time")
                if not isinstance(event_time, str):
                    raise ValueError("'event_time' must be a string")
                timestamp = datetime.strptime(event_time, EVENT_TIME_FORMAT).replace(
                    tzinfo=timezone.utc
                )
            except (json.JSONDecodeError, ValueError) as error:
                raise ValueError(
                    f"Invalid event on line {line_number} of {input_path}: {error}"
                ) from error
            events.append((timestamp, event))

    if not events:
        raise ValueError(f"No events found in {input_path}")

    events.sort(key=lambda item: item[0])
    return events


def replay_events(
    events: list[tuple[datetime, dict[str, object]]],
    speed: float,
    output: TextIO,
    kinesis_client: Optional[KinesisClient] = None,
    stream_name: Optional[str] = None,
    max_events: Optional[int] = None,
) -> int:
    events_to_replay = events if max_events is None else events[:max_events]
    first_source_time = events[0][0]
    start_monotonic = time.monotonic()
    sent_count = 0

    for source_time, source_event in events_to_replay:
        elapsed = (source_time - first_source_time).total_seconds() / speed
        delay = start_monotonic + elapsed - time.monotonic()
        if delay > 0:
            time.sleep(delay)

        event = dict(source_event)
        event["event_time"] = datetime.now(timezone.utc).strftime(EVENT_TIME_FORMAT)
        event_data = json.dumps(event, ensure_ascii=False, separators=(",", ":"))

        if kinesis_client is not None and stream_name is not None:
            partition_key = str(
                event.get("user_session") or event.get("user_id") or "simulator"
            )
            kinesis_client.put_record(
                StreamName=stream_name,
                Data=event_data.encode("utf-8"),
                PartitionKey=partition_key,
            )
        else:
            output.write(event_data + "\n")
            output.flush()
        sent_count += 1

    return sent_count


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Replay historical e-commerce events in timestamp order, pacing them "
            "using the gaps in the source data."
        )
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
        default=3600.0,
        metavar="FACTOR",
        help=(
            "historical time elapsed per real second; 3600 means one historical "
            "hour per second (default: 3600)"
        ),
    )
    parser.add_argument(
        "--max-events",
        type=positive_int,
        help="stop after replaying this many events",
    )
    parser.add_argument(
        "--stream-name",
        help="send events to this AWS Kinesis Data Stream instead of stdout",
    )
    parser.add_argument(
        "--region",
        help="AWS region for Kinesis (uses the AWS SDK default if omitted)",
    )
    args = parser.parse_args()

    events = load_events(args.input)
    kinesis_client = None
    if args.stream_name:
        try:
            import boto3
        except ImportError:
            parser.error(
                "boto3 is required for Kinesis output; install it with "
                "'python -m pip install boto3'"
            )
        kinesis_client = boto3.client("kinesis", region_name=args.region)
        destination = f"Kinesis stream {args.stream_name}"
    else:
        destination = "stdout"

    print(
        f"Replaying {min(len(events), args.max_events or len(events))} events "
        f"to {destination} at {args.speed:g}x historical time",
        file=sys.stderr,
    )
    sent_count = replay_events(
        events,
        speed=args.speed,
        output=sys.stdout,
        kinesis_client=kinesis_client,
        stream_name=args.stream_name,
        max_events=args.max_events,
    )
    print(f"Replayed {sent_count} events", file=sys.stderr)


if __name__ == "__main__":
    main()