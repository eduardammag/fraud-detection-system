import boto3
import os
import zipfile
from pathlib import Path
from dotenv import load_dotenv
from botocore.exceptions import ClientError, NoCredentialsError
from botocore.config import Config

# ENV
load_dotenv(r"C:\Users\dudda\Downloads\fraud-detection-system\.env")
region = os.getenv("AWS_DEFAULT_REGION")
STREAM_NAME = "fraud-stream"
TABLE_NAME = "fraud-transactions"
TOPIC_NAME = "fraud-alert-topic"
FUNCTION_NAME = "fraud-processor"
ACCOUNT_ID = "088918363933"
ROLE_ARN = f"arn:aws:iam::{ACCOUNT_ID}:role/ModLabRole"
KINESIS_BATCH_SIZE = 100
EMAIL_ALERT = os.getenv("EMAIL_ALERT")

# AWS CLIENT CONFIG (ANTI-TRAVAMENTO)

config = Config(
    connect_timeout=5,
    read_timeout=20,
    retries={"max_attempts": 3}
)

kinesis = boto3.client("kinesis", region_name=region, config=config)
dynamodb = boto3.client("dynamodb", region_name=region, config=config)
sns = boto3.client("sns", region_name=region, config=config)
lambda_client = boto3.client("lambda", region_name=region, config=config)
sts = boto3.client("sts", region_name=region, config=config)

manual_steps = []

def log_step(service, msg):
    manual_steps.append({"service": service, "message": msg})

# CREDENCIAIS
print("\n=== VALIDANDO CREDENCIAIS AWS ===\n")

try:
    identity = sts.get_caller_identity()
    print(" Credenciais OK")
    print("Account:", identity["Account"])
    print("ARN:", identity["Arn"])
except (ClientError, NoCredentialsError) as e:
    print(" Erro de credenciais:", e)
    exit()

# KINESIS (WAIT REAL)
print("\n=== KINESIS ===\n")

try:
    streams = kinesis.list_streams()["StreamNames"]

    if STREAM_NAME not in streams:
        print("Criando Kinesis stream...")

        kinesis.create_stream(
            StreamName=STREAM_NAME,
            ShardCount=1
        )

        waiter = kinesis.get_waiter("stream_exists")
        waiter.wait(StreamName=STREAM_NAME)

        print(" Kinesis ACTIVE")
    else:
        print(" Kinesis já existe")

except Exception as e:
    print("Erro Kinesis:", e)
    log_step("Kinesis", f"Criar stream {STREAM_NAME} manualmente no console")

# DYNAMODB (WAIT CORRETO)

print("\n=== DYNAMODB ===\n")

try:
    tables = dynamodb.list_tables()["TableNames"]

    if TABLE_NAME not in tables:
        print("Criando DynamoDB...")

        dynamodb.create_table(
            TableName=TABLE_NAME,
            KeySchema=[
                {"AttributeName": "transaction_id", "KeyType": "HASH"}
            ],
            AttributeDefinitions=[
                {"AttributeName": "transaction_id", "AttributeType": "S"}
            ],
            BillingMode="PAY_PER_REQUEST"
        )

        waiter = dynamodb.get_waiter("table_exists")
        waiter.wait(TableName=TABLE_NAME)

        print(" DynamoDB ACTIVE")
    else:
        print(" DynamoDB já existe")

except Exception as e:
    print("Erro DynamoDB:", e)
    log_step("DynamoDB", "Criar tabela manualmente")

# SNS

print("\n=== SNS ===\n")

topic_arn = None

try:
    response = sns.create_topic(Name=TOPIC_NAME)
    topic_arn = response["TopicArn"]

    print("SNS Topic:", topic_arn)

    if EMAIL_ALERT:
        sns.subscribe(
            TopicArn=topic_arn,
            Protocol="email",
            Endpoint=EMAIL_ALERT
        )
        print("Confirme o e-mail do SNS")

except Exception as e:
    print("Erro SNS:", e)
    log_step("SNS", "Criar topic + subscription manual")

# ZIP LAMBDA

print("\n=== ZIP LAMBDA ===\n")

lambda_zip_ok = False

try:
    BASE_DIR = Path(__file__).resolve().parent.parent
    lambda_path = BASE_DIR / "lambda_functions" / "lambda_function.py"

    if not os.path.exists(lambda_path):
        raise Exception("lambda_function.py não encontrado")

    with zipfile.ZipFile("lambda.zip", "w") as z:
        z.write(lambda_path, arcname="lambda_function.py")

    lambda_zip_ok = True
    print(" Lambda zip criada")

except Exception as e:
    print("Erro ZIP:", e)
    log_step("Lambda File", "Criar lambda_function.py corretamente")

# LAMBDA

print("\n=== LAMBDA ===\n")

if lambda_zip_ok:

    try:
        lambda_client.get_function(FunctionName=FUNCTION_NAME)

        print("ℹ Lambda já existe")
        print("Atualizando código da Lambda...")

        with open("lambda.zip", "rb") as f:
            lambda_client.update_function_code(
                FunctionName=FUNCTION_NAME,
                ZipFile=f.read()
            )

        print(" Lambda atualizada")

    except ClientError as e:
        if e.response["Error"]["Code"] == "ResourceNotFoundException":

            try:
                if not topic_arn:
                    raise Exception("SNS não criado")

                with open("lambda.zip", "rb") as f:
                    code = f.read()

                lambda_client.create_function(
                    FunctionName=FUNCTION_NAME,
                    Runtime="python3.11",
                    Role=ROLE_ARN,
                    Handler="lambda_function.lambda_handler",
                    Code={"ZipFile": code},
                    Timeout=30,
                    Environment={
                        "Variables": {
                            "TOPIC_ARN": topic_arn,
                            "TABLE_NAME": TABLE_NAME
                        }
                    }
                )

                print(" Lambda criada")

            except Exception as e:
                print("Erro Lambda:", e)
                log_step("Lambda", "Criar função manualmente no console")

# =========================================
# EVENT SOURCE MAPPING (KINESIS -> LAMBDA)
# =========================================

print("\n=== EVENT SOURCE MAPPING ===\n")

try:

    stream_arn = kinesis.describe_stream(
        StreamName=STREAM_NAME
    )["StreamDescription"]["StreamARN"]

    mappings = lambda_client.list_event_source_mappings(
        FunctionName=FUNCTION_NAME
    )["EventSourceMappings"]

    existing_mapping = next(
        (
            m for m in mappings
            if m.get("EventSourceArn") == stream_arn
        ),
        None
    )

    # =========================================
    # SE JÁ EXISTE
    # =========================================

    if existing_mapping:

        print("ℹ Event source mapping encontrado")

        # Se estiver desabilitado -> reativa
        if existing_mapping["State"] != "Enabled":

            lambda_client.update_event_source_mapping(
                UUID=existing_mapping["UUID"],
                Enabled=True
            )

            print(" Mapping reativado")

        else:
            print(" Mapping já ativo")

    # =========================================
    # SE NÃO EXISTE
    # =========================================

    else:

        lambda_client.create_event_source_mapping(
            EventSourceArn=stream_arn,
            FunctionName=FUNCTION_NAME,
            StartingPosition="LATEST",
            BatchSize=KINESIS_BATCH_SIZE,
            Enabled=True
        )

        print(" Novo mapping criado")

except Exception as e:
    print("Erro Event Source Mapping:", e)

try:
    stream_arn = kinesis.describe_stream(
        StreamName=STREAM_NAME
    )["StreamDescription"]["StreamARN"]

    mappings = lambda_client.list_event_source_mappings(
        FunctionName=FUNCTION_NAME
    )["EventSourceMappings"]

    existing_mapping = next(
        (
            m for m in mappings
            if m.get("EventSourceArn") == stream_arn
        ),
        None
    )

    if existing_mapping and existing_mapping.get("BatchSize") != KINESIS_BATCH_SIZE:
        lambda_client.update_event_source_mapping(
            UUID=existing_mapping["UUID"],
            BatchSize=KINESIS_BATCH_SIZE
        )

        print(f" BatchSize atualizado para {KINESIS_BATCH_SIZE}")

except Exception as e:
    print("Erro ao atualizar BatchSize:", e)

# FINAL REPORT

print("\n==============================")
print("FINAL")
print("==============================\n")

if not manual_steps:
    print(" Infra criada 100% automaticamente!")
else:
    print(" Alguns passos precisam de atenção:\n")

    for i, step in enumerate(manual_steps, 1):
        print(f"{i}. [{step['service']}] {step['message']}")

print("\nFim.")
