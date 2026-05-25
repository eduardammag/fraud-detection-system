import json
import boto3
import os
import base64
from decimal import Decimal

sns = boto3.client("sns")
dynamodb = boto3.resource("dynamodb")

TABLE_NAME = os.environ.get("TABLE_NAME", "fraud-transactions")
TOPIC_ARN = os.environ.get("TOPIC_ARN")

table = dynamodb.Table(TABLE_NAME)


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
        "fraud": bool(transaction.get("fraud", False))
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
