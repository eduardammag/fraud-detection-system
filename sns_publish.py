import boto3
import os
from dotenv import load_dotenv

load_dotenv()

sns = boto3.client(
    'sns',
    region_name=os.getenv('AWS_DEFAULT_REGION')
)

topics = sns.list_topics()['Topics']

for topic in topics:

    if 'fraud-alert-topic' in topic['TopicArn']:

        sns.publish(
            TopicArn=topic['TopicArn'],
            Subject='Teste',
            Message='Alerta manual de fraude'
        )