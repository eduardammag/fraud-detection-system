import boto3
import json
import random
import uuid
import time
from faker import Faker
from dotenv import load_dotenv
import os

load_dotenv()

fake = Faker()

kinesis = boto3.client(
    'kinesis',
    region_name=os.getenv('AWS_DEFAULT_REGION')
)

STREAM_NAME = os.getenv('RAW_STREAM_NAME', 'raw-transactions')

while True:
    amount = random.randint(10, 100000)
    transaction = {
        'transaction_id': str(uuid.uuid4()),
        'user': fake.name(),
        'country': random.choice(['BR', 'US', 'RU', 'CN', 'CA', 'AR', 'MX', 'FR', 'DE', 'IT', 'JP', 'IN', 'AU', 'ZA', 'EG']),
        'amount': amount,
        'timestamp': time.time()
    }

    print(transaction)

    kinesis.put_record(
        StreamName=STREAM_NAME,
        Data=json.dumps(transaction),
        PartitionKey=transaction['transaction_id']
    )

    time.sleep(0.001)
    # time.sleep(1)
