import json
import os

from pyflink.common import WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kinesis import FlinkKinesisConsumer, FlinkKinesisProducer

from fraud_detection import detect_fraud


AWS_REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
RAW_STREAM_NAME = os.getenv("RAW_STREAM_NAME", "raw-transactions")
ENRICHED_STREAM_NAME = os.getenv("ENRICHED_STREAM_NAME", "enriched-transactions")


def enrich_message(message):
    transaction = json.loads(message)
    enriched = detect_fraud(transaction)
    return json.dumps(enriched)


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    consumer_properties = {
        "aws.region": AWS_REGION,
        "flink.stream.initpos": "LATEST"
    }

    producer_properties = {
        "aws.region": AWS_REGION
    }

    source = FlinkKinesisConsumer(
        RAW_STREAM_NAME,
        SimpleStringSchema(),
        consumer_properties
    )

    sink = FlinkKinesisProducer(
        SimpleStringSchema(),
        producer_properties
    )
    sink.set_default_stream(ENRICHED_STREAM_NAME)
    sink.set_default_partition("fraud")

    (
        env.add_source(source)
        .assign_timestamps_and_watermarks(WatermarkStrategy.no_watermarks())
        .map(enrich_message)
        .add_sink(sink)
    )

    env.execute("fraud-detection-flink-app")


if __name__ == "__main__":
    main()
