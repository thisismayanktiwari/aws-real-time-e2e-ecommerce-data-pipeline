import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import time
from typing import Callable, Optional


DEFAULT_INPUT = (
    Path(__file__).resolve().parent.parent
    / "sample_data"
    / "2020-Apr-sample-25000.jsonl"
)
EVENT_TIME_FORMAT = "%Y-%m-%d %H:%M:%S UTC"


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
    event_sink: Callable[[dict[str, object]], None],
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
        event_sink(event)
        sent_count += 1

    return sent_count
