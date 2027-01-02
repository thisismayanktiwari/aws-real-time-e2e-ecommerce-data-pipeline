import os

import pytest

from kinesis_firehose.env_config import load_env_file


def test_load_env_file_sets_values_without_overriding_environment(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "KINESIS_STREAM_NAME=from-file\n"
        "AWS_DEFAULT_REGION='us-east-1'\n"
        "EMPTY_VALUE=\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("KINESIS_STREAM_NAME", "from-shell")
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)
    monkeypatch.delenv("EMPTY_VALUE", raising=False)

    load_env_file(env_file)

    assert os.environ["KINESIS_STREAM_NAME"] == "from-shell"
    assert os.environ["AWS_DEFAULT_REGION"] == "us-east-1"
    assert "EMPTY_VALUE" not in os.environ


def test_load_env_file_rejects_invalid_entries(tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text("not an assignment\n", encoding="utf-8")

    with pytest.raises(ValueError, match="line 1"):
        load_env_file(env_file)
