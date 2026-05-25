import json
import os
import time

import boto3
from dotenv import load_dotenv

from fraud_detection import detect_fraud


load_dotenv()

AWS_REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
RAW_STREAM_NAME = os.getenv("RAW_STREAM_NAME", "raw-transactions")
ENRICHED_STREAM_NAME = os.getenv("ENRICHED_STREAM_NAME", "enriched-transactions")

kinesis = boto3.client("kinesis", region_name=AWS_REGION)


def get_shard_iterator():
    stream = kinesis.describe_stream(StreamName=RAW_STREAM_NAME)["StreamDescription"]
    shard_id = stream["Shards"][0]["ShardId"]

    response = kinesis.get_shard_iterator(
        StreamName=RAW_STREAM_NAME,
        ShardId=shard_id,
        ShardIteratorType="LATEST"
    )

    return response["ShardIterator"]


def main():
    shard_iterator = get_shard_iterator()
    print(f"Lendo {RAW_STREAM_NAME} e publicando em {ENRICHED_STREAM_NAME}")

    while True:
        response = kinesis.get_records(
            ShardIterator=shard_iterator,
            Limit=100
        )
        shard_iterator = response["NextShardIterator"]

        for record in response["Records"]:
            transaction = json.loads(record["Data"].decode("utf-8"))
            enriched = detect_fraud(transaction)

            kinesis.put_record(
                StreamName=ENRICHED_STREAM_NAME,
                Data=json.dumps(enriched),
                PartitionKey=enriched["transaction_id"]
            )

            print(enriched)

        time.sleep(0.5)


if __name__ == "__main__":
    main()
