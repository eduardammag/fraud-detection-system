import boto3
import os
from dotenv import load_dotenv

load_dotenv()

region = os.getenv("AWS_DEFAULT_REGION")

kinesis = boto3.client('kinesis', region_name=region)
dynamodb = boto3.client('dynamodb', region_name=region)
sns = boto3.client('sns', region_name=region)
lambda_client = boto3.client('lambda', region_name=region)
iam = boto3.client('iam', region_name=region)

STREAM_NAME = 'fraud-stream'
TABLE_NAME = 'fraud-transactions'
TOPIC_NAME = 'fraud-alert-topic'
ROLE_NAME = 'FraudLambdaRole'
FUNCTION_NAME = 'fraud-processor'

print("Removendo Lambda...")
# try:
#     lambda_client.delete_function(FunctionName=FUNCTION_NAME)
# except:
#     pass

print("Removendo Kinesis...")
try:
    kinesis.delete_stream(StreamName=STREAM_NAME)
except:
    pass

print("Removendo DynamoDB...")
try:
    dynamodb.delete_table(TableName=TABLE_NAME)
except:
    pass

print("Removendo SNS...")
try:
    topics = sns.list_topics()['Topics']
    for topic in topics:
        if TOPIC_NAME in topic['TopicArn']:
            sns.delete_topic(TopicArn=topic['TopicArn'])
except:
    pass

# print("Removendo IAM Role...")
# try:
#     iam.detach_role_policy(
#         RoleName=ROLE_NAME,
#         PolicyArn='arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole'
#     )

#     iam.detach_role_policy(
#         RoleName=ROLE_NAME,
#         PolicyArn='arn:aws:iam::aws:policy/AmazonDynamoDBFullAccess'
#     )

#     iam.detach_role_policy(
#         RoleName=ROLE_NAME,
#         PolicyArn='arn:aws:iam::aws:policy/AmazonSNSFullAccess'
#     )

#     iam.delete_role(RoleName=ROLE_NAME)
# except:
#     pass

print("Infraestrutura removida.")
