import json
import boto3
import os
import base64
import time
from decimal import Decimal
from boto3.dynamodb.types import TypeDeserializer
from botocore.exceptions import ClientError

sns = boto3.client("sns")
dynamodb = boto3.resource("dynamodb")

TABLE_NAME = os.environ.get("TABLE_NAME", "fraud-transactions")
TOPIC_ARN = os.environ.get("TOPIC_ARN")
CONNECTIONS_TABLE = os.environ.get("CONNECTIONS_TABLE", "fraud-ws-connections")
WS_API_ENDPOINT = os.environ.get("WS_API_ENDPOINT")

table = dynamodb.Table(TABLE_NAME)
connections_table = dynamodb.Table(CONNECTIONS_TABLE)
deserializer = TypeDeserializer()


# =========================================================
# HELPERS
# =========================================================

def decode_kinesis_record(record):
    """Decodifica evento vindo do Kinesis"""
    payload = base64.b64decode(record["kinesis"]["data"])
    return json.loads(payload)


def convert_decimal_safe(value):
    try:
        return Decimal(str(value))
    except:
        return Decimal("0")


def process_transaction(transaction):
    # =====================================================
    # VALIDAÃ‡ÃƒO MÃNIMA
    # =====================================================

    required_fields = ["transaction_id", "user", "country", "amount"]

    for field in required_fields:
        if field not in transaction:
            raise Exception(f"Campo obrigatÃ³rio faltando: {field}")

    # =====================================================
    # ITEM DYNAMODB
    # =====================================================

    item = {
        "transaction_id": transaction["transaction_id"],
        "user": transaction["user"],
        "country": transaction["country"],
        "amount": convert_decimal_safe(transaction["amount"]),
        "timestamp": convert_decimal_safe(transaction.get("timestamp", 0)),
        "fraud": bool(transaction.get("fraud", False)),
        "risk_score": convert_decimal_safe(transaction.get("risk_score", 0)),
        "fraud_reasons": transaction.get("fraud_reasons", [])
    }

    table.put_item(Item=item)

    # =====================================================
    # ALERTA SNS (sÃ³ se fraude)
    # =====================================================

    if item["fraud"]:

        message = f"""
 !!!!!! FRAUDE DETECTADA !!!!! ¨

UsuÃ¡rio: {item['user']}
Valor: {item['amount']}
PaÃ­s: {item['country']}
"""

        sns.publish(
            TopicArn=TOPIC_ARN,
            Subject="Fraude Detectada",
            Message=message
        )


# =========================================================
# LAMBDA HANDLER
# =========================================================

def lambda_handler(event, context):

    try:
        # =====================================================
        # SUPORTE A KINESIS OU TESTE LOCAL/API
        # =====================================================

        if "Records" in event:
            # KINESIS
            transaction = decode_kinesis_record(event["Records"][0])

        elif "body" in event:
            # API GATEWAY
            transaction = json.loads(event["body"])

        else:
            # TESTE DIRETO
            transaction = event

        # =====================================================
        # VALIDAÇÃO MÍNIMA
        # =====================================================

        required_fields = ["transaction_id", "user", "country", "amount"]

        for field in required_fields:
            if field not in transaction:
                raise Exception(f"Campo obrigatório faltando: {field}")

        # =====================================================
        # ITEM DYNAMODB
        # =====================================================

        item = {
            "transaction_id": transaction["transaction_id"],
            "user": transaction["user"],
            "country": transaction["country"],
            "amount": convert_decimal_safe(transaction["amount"]),
            "timestamp": convert_decimal_safe(transaction.get("timestamp", 0)),
            "fraud": bool(transaction.get("fraud", False))
        }

        table.put_item(Item=item)

        # =====================================================
        # ALERTA SNS (só se fraude)
        # =====================================================

        if item["fraud"]:

            message = f"""
🚨 FRAUDE DETECTADA 🚨

Usuário: {item['user']}
Valor: {item['amount']}
País: {item['country']}
"""

            sns.publish(
                TopicArn=TOPIC_ARN,
                Subject="Fraude Detectada",
                Message=message
            )

        return {
            "statusCode": 200,
            "body": json.dumps("Processado com sucesso")
        }

    except Exception as e:

        print("Erro na Lambda:", str(e))

        return {
            "statusCode": 500,
            "body": json.dumps(f"Erro: {str(e)}")
        }


def lambda_handler(event, context):

    try:
        if "Records" in event:
            transactions = [
                decode_kinesis_record(record)
                for record in event["Records"]
            ]
        elif "body" in event:
            transactions = [json.loads(event["body"])]
        else:
            transactions = [event]

        for transaction in transactions:
            process_transaction(transaction)

        return {
            "statusCode": 200,
            "body": json.dumps(
                f"{len(transactions)} transacao(oes) processada(s) com sucesso"
            )
        }

    except Exception as e:
        print("Erro na Lambda:", str(e))

        return {
            "statusCode": 500,
            "body": json.dumps(f"Erro: {str(e)}")
        }


def json_safe(value):
    if isinstance(value, Decimal):
        if value % 1 == 0:
            return int(value)
        return float(value)

    if isinstance(value, dict):
        return {key: json_safe(item) for key, item in value.items()}

    if isinstance(value, list):
        return [json_safe(item) for item in value]

    return value


def deserialize_dynamo_image(image):
    return {
        key: json_safe(deserializer.deserialize(value))
        for key, value in image.items()
    }


def websocket_response(status_code, body=None):
    return {
        "statusCode": status_code,
        "body": json.dumps(body or {})
    }


def handle_websocket_event(event):
    request_context = event.get("requestContext", {})
    connection_id = request_context.get("connectionId")
    route_key = request_context.get("routeKey")

    if not connection_id:
        return websocket_response(400, {"message": "connectionId ausente"})

    if route_key == "$connect":
        connections_table.put_item(
            Item={
                "connection_id": connection_id,
                "connected_at": int(time.time())
            }
        )
        return websocket_response(200, {"message": "conectado"})

    if route_key == "$disconnect":
        connections_table.delete_item(
            Key={"connection_id": connection_id}
        )
        return websocket_response(200, {"message": "desconectado"})

    return websocket_response(200, {"message": "ok"})


def send_to_connection(connection_id, payload):
    if not WS_API_ENDPOINT:
        print("WS_API_ENDPOINT nao configurado")
        return

    api_gateway = boto3.client(
        "apigatewaymanagementapi",
        endpoint_url=WS_API_ENDPOINT
    )

    try:
        api_gateway.post_to_connection(
            ConnectionId=connection_id,
            Data=json.dumps(payload).encode("utf-8")
        )
    except ClientError as exc:
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        error_code = exc.response.get("Error", {}).get("Code")

        if status == 410 or error_code == "GoneException":
            connections_table.delete_item(
                Key={"connection_id": connection_id}
            )
            return

        raise


def publish_dynamo_stream_records(records):
    sent = 0

    response = connections_table.scan(
        ProjectionExpression="connection_id"
    )
    connections = response.get("Items", [])

    while "LastEvaluatedKey" in response:
        response = connections_table.scan(
            ProjectionExpression="connection_id",
            ExclusiveStartKey=response["LastEvaluatedKey"]
        )
        connections.extend(response.get("Items", []))

    for record in records:
        if record.get("eventName") != "INSERT":
            continue

        image = record.get("dynamodb", {}).get("NewImage")
        if not image:
            continue

        payload = {
            "type": "transaction",
            "transaction": deserialize_dynamo_image(image)
        }

        for connection in connections:
            send_to_connection(connection["connection_id"], payload)
            sent += 1

    return {
        "statusCode": 200,
        "body": json.dumps({"sent": sent})
    }


def lambda_handler(event, context):
    try:
        if "requestContext" in event:
            return handle_websocket_event(event)

        if "Records" in event:
            records = event["Records"]

            if records and "kinesis" in records[0]:
                for record in records:
                    process_transaction(decode_kinesis_record(record))

                return {
                    "statusCode": 200,
                    "body": json.dumps(f"{len(records)} transacao(oes) processada(s)")
                }

            if records and "dynamodb" in records[0]:
                return publish_dynamo_stream_records(records)

        if "body" in event:
            process_transaction(json.loads(event["body"]))
        else:
            process_transaction(event)

        return {
            "statusCode": 200,
            "body": json.dumps("Processado com sucesso")
        }

    except Exception as e:
        print("Erro na Lambda:", str(e))

        return {
            "statusCode": 500,
            "body": json.dumps(f"Erro: {str(e)}")
        }
