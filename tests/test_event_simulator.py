from datetime import datetime, timezone
import io
import json

import jsonl_realtime_event_simulator as simulator
import stream_producer.event_replay as event_replay


def test_replay_events_writes_jsonl_to_stdout_sink(monkeypatch):
    event = {"event_time": "2020-04-01 00:00:00 UTC", "user_id": 17}
    timestamp = datetime(2020, 4, 1, tzinfo=timezone.utc)
    output = io.StringIO()
    monkeypatch.setattr(event_replay.time, "monotonic", lambda: 1.0)
    monkeypatch.setattr(event_replay.time, "sleep", lambda _delay: None)

    count = simulator.replay_events(
        [(timestamp, event)],
        speed=1,
        event_sink=lambda replayed: simulator.write_stdout_event(replayed, output),
    )

    written = json.loads(output.getvalue())
    assert count == 1
    assert written["user_id"] == 17
    assert written["event_time"] != event["event_time"]
    assert output.getvalue().endswith("\n")


def test_load_events_sorts_by_event_time(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"event_time":"2020-04-02 00:00:00 UTC"}\n'
        '{"event_time":"2020-04-01 00:00:00 UTC"}\n',
        encoding="utf-8",
    )

    events = simulator.load_events(input_path)

    assert [event["event_time"] for _, event in events] == [
        "2020-04-01 00:00:00 UTC",
        "2020-04-02 00:00:00 UTC",
    ]
