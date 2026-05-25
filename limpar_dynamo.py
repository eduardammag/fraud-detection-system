import boto3
import os
from dotenv import load_dotenv

load_dotenv()

TABLE_NAME = os.getenv("TABLE_NAME", "fraud-transactions")

dynamodb = boto3.resource(
    "dynamodb",
    region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1")
)

table = dynamodb.Table(TABLE_NAME)

print(f"Limpando itens da tabela: {TABLE_NAME}")

response = table.scan()
items = response.get("Items", [])

while "LastEvaluatedKey" in response:
    response = table.scan(ExclusiveStartKey=response["LastEvaluatedKey"])
    items.extend(response.get("Items", []))

print(f"Total de itens encontrados: {len(items)}")

with table.batch_writer() as batch:
    for item in items:
        batch.delete_item(
            Key={
                "transaction_id": item["transaction_id"]
            }
        )

print("Tabela limpa com sucesso, sem excluir o DynamoDB.")