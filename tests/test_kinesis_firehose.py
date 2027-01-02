import kinesis_stream_producer as producer
import create_firehose_delivery_stream as firehose


class FakeKinesisClient:
    def __init__(self):
        self.records = []

    def put_record(self, **kwargs):
        self.records.append(kwargs)


def test_put_event_uses_session_key_and_json_bytes():
    client = FakeKinesisClient()

    producer.put_event(
        client,
        "events",
        {"event_time": "2020-04-01 00:00:00 UTC", "user_session": "session-1"},
    )

    assert client.records == [
        {
            "StreamName": "events",
            "Data": (
                b'{"event_time":"2020-04-01 00:00:00 UTC",'
                b'"user_session":"session-1"}'
            ),
            "PartitionKey": "session-1",
        }
    ]


def test_firehose_delivery_stream_uses_bronze_s3_prefix():
    request = firehose.build_delivery_stream_request(
        "events-to-bronze",
        "arn:aws:kinesis:us-east-1:123456789012:stream/events",
        "arn:aws:s3:::data-lake",
        "arn:aws:iam::123456789012:role/firehose",
    )

    assert request["DeliveryStreamType"] == "KinesisStreamAsSource"
    assert request["KinesisStreamSourceConfiguration"]["KinesisStreamARN"].endswith(
        ":stream/events"
    )
    destination = request["ExtendedS3DestinationConfiguration"]
    assert destination["Prefix"].startswith("bronze/raw/")
    assert destination["Prefix"].endswith("!{timestamp:HH}/")
    assert destination["CompressionFormat"] == "GZIP"


class FakeFirehoseClient:
    def __init__(self):
        self.request = None
        self.describe_count = 0

    def create_delivery_stream(self, **kwargs):
        self.request = kwargs
        return {"DeliveryStreamARN": "arn:aws:firehose:us-east-1:123456789012:deliverystream/events-to-bronze"}

    def describe_delivery_stream(self, *, DeliveryStreamName):
        self.describe_count += 1
        return {
            "DeliveryStreamDescription": {
                "DeliveryStreamName": DeliveryStreamName,
                "DeliveryStreamStatus": "ACTIVE",
            }
        }


def test_create_delivery_stream_waits_until_active():
    client = FakeFirehoseClient()

    arn = firehose.create_delivery_stream(
        client,
        "events-to-bronze",
        "kinesis-arn",
        "bucket-arn",
        "role-arn",
    )

    assert arn.endswith(":deliverystream/events-to-bronze")
    assert client.describe_count == 1
