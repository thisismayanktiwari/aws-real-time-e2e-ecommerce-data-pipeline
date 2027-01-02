import argparse
import json
from pathlib import Path
import sys
from typing import TextIO


REPOSITORY_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPOSITORY_ROOT))

from stream_producer.event_replay import (  # noqa: E402
    DEFAULT_INPUT,
    load_events,
    positive_float,
    positive_int,
    replay_events,
)


def write_stdout_event(event: dict[str, object], output: TextIO) -> None:
    output.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n")
    output.flush()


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
        default=3600,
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
    args = parser.parse_args()

    events = load_events(args.input)
    print(
        f"Replaying {min(len(events), args.max_events or len(events))} events "
        f"to stdout at {args.speed:g}x historical time",
        file=sys.stderr,
    )
    sent_count = replay_events(
        events,
        speed=args.speed,
        event_sink=lambda event: write_stdout_event(event, sys.stdout),
        max_events=args.max_events,
    )
    print(f"Replayed {sent_count} events", file=sys.stderr)


if __name__ == "__main__":
    main()