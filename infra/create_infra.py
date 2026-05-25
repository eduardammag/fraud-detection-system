import boto3
import os
import zipfile
import traceback
from pathlib import Path
from dotenv import load_dotenv
from botocore.exceptions import ClientError, NoCredentialsError
from botocore.config import Config

# ENV
load_dotenv(r"C:\Users\dudda\Downloads\fraud-detection-system\.env")
region = os.getenv("AWS_DEFAULT_REGION")
RAW_STREAM_NAME = "raw-transactions"
ENRICHED_STREAM_NAME = "enriched-transactions"
STREAM_NAME = ENRICHED_STREAM_NAME
TABLE_NAME = "fraud-transactions"
TOPIC_NAME = "fraud-alert-topic"
FUNCTION_NAME = "fraud-processor"
ACCOUNT_ID = "088918363933"
ROLE_ARN = f"arn:aws:iam::{ACCOUNT_ID}:role/ModLabRole"
KINESIS_BATCH_SIZE = 100
CONNECTIONS_TABLE = "fraud-ws-connections"
WS_API_NAME = "fraud-dashboard-ws"
WS_STAGE_NAME = "prod"
WS_CONNECTION_FUNCTION_NAME = "fraud-ws-connection-handler"
DDB_STREAM_FUNCTION_NAME = "fraud-dynamo-stream-publisher"
DDB_STREAM_BATCH_SIZE = 100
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
apigatewayv2 = boto3.client("apigatewayv2", region_name=region, config=config)
sts = boto3.client("sts", region_name=region, config=config)

manual_steps = []

def log_step(service, msg):
    manual_steps.append({"service": service, "message": msg})

def create_zip(zip_name, source_file):
    BASE_DIR = Path(__file__).resolve().parent.parent
    source_path = BASE_DIR / "lambda_functions" / source_file

    if not source_path.exists():
        raise Exception(f"{source_file} nao encontrado")

    with zipfile.ZipFile(zip_name, "w") as z:
        z.write(source_path, arcname=source_file)

def upsert_lambda(function_name, source_file, env_vars=None, timeout=30):
    zip_name = f"{function_name}.zip"
    create_zip(zip_name, source_file)

    with open(zip_name, "rb") as f:
        code = f.read()

    try:
        lambda_client.get_function(FunctionName=function_name)
        lambda_client.update_function_code(
            FunctionName=function_name,
            ZipFile=code
        )

        waiter = lambda_client.get_waiter("function_updated")
        waiter.wait(FunctionName=function_name)

        if env_vars is not None:
            lambda_client.update_function_configuration(
                FunctionName=function_name,
                Environment={"Variables": env_vars},
                Timeout=timeout
            )

            waiter = lambda_client.get_waiter("function_updated")
            waiter.wait(FunctionName=function_name)

    except ClientError as e:
        if e.response["Error"]["Code"] != "ResourceNotFoundException":
            raise

        lambda_client.create_function(
            FunctionName=function_name,
            Runtime="python3.11",
            Role=ROLE_ARN,
            Handler=f"{Path(source_file).stem}.lambda_handler",
            Code={"ZipFile": code},
            Timeout=timeout,
            Environment={"Variables": env_vars or {}}
        )

        waiter = lambda_client.get_waiter("function_active")
        waiter.wait(FunctionName=function_name)

    return lambda_client.get_function(FunctionName=function_name)["Configuration"]

def add_lambda_permission(function_name, statement_id, principal, source_arn):
    try:
        lambda_client.add_permission(
            FunctionName=function_name,
            StatementId=statement_id,
            Action="lambda:InvokeFunction",
            Principal=principal,
            SourceArn=source_arn
        )
    except ClientError as e:
        if e.response["Error"]["Code"] != "ResourceConflictException":
            raise

def upsert_env_value(key, value):
    BASE_DIR = Path(__file__).resolve().parent.parent
    env_path = BASE_DIR / ".env"

    lines = []
    if env_path.exists():
        lines = env_path.read_text(encoding="utf-8").splitlines()

    updated = False
    next_lines = []

    for line in lines:
        if line.startswith(f"{key}="):
            next_lines.append(f"{key}={value}")
            updated = True
        else:
            next_lines.append(line)

    if not updated:
        next_lines.append(f"{key}={value}")

    env_path.write_text("\n".join(next_lines) + "\n", encoding="utf-8")

def ensure_kinesis_stream(stream_name):
    streams = kinesis.list_streams()["StreamNames"]

    if stream_name not in streams:
        print(f"Criando Kinesis stream {stream_name}...")

        kinesis.create_stream(
            StreamName=stream_name,
            ShardCount=1
        )

        waiter = kinesis.get_waiter("stream_exists")
        waiter.wait(StreamName=stream_name)

        print(f" {stream_name} ACTIVE")
    else:
        print(f" {stream_name} ja existe")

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
    ensure_kinesis_stream(RAW_STREAM_NAME)
    ensure_kinesis_stream(ENRICHED_STREAM_NAME)
    upsert_env_value("RAW_STREAM_NAME", RAW_STREAM_NAME)
    upsert_env_value("ENRICHED_STREAM_NAME", ENRICHED_STREAM_NAME)

except Exception as e:
    print("Erro Kinesis:", e)
    log_step("Kinesis", "Criar streams raw-transactions e enriched-transactions manualmente no console")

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
            BillingMode="PAY_PER_REQUEST",
            StreamSpecification={
                "StreamEnabled": True,
                "StreamViewType": "NEW_IMAGE"
            }
        )

        waiter = dynamodb.get_waiter("table_exists")
        waiter.wait(TableName=TABLE_NAME)

        print(" DynamoDB ACTIVE")
    else:
        print(" DynamoDB ja existe")

except Exception as e:
    print("Erro DynamoDB:", e)
    log_step("DynamoDB", "Criar tabela manualmente")

try:
    table_description = dynamodb.describe_table(TableName=TABLE_NAME)["Table"]
    stream_enabled = table_description.get("StreamSpecification", {}).get("StreamEnabled")

    if not stream_enabled:
        dynamodb.update_table(
            TableName=TABLE_NAME,
            StreamSpecification={
                "StreamEnabled": True,
                "StreamViewType": "NEW_IMAGE"
            }
        )

        waiter = dynamodb.get_waiter("table_exists")
        waiter.wait(TableName=TABLE_NAME)
        print(" DynamoDB Streams ativado")
    else:
        print(" DynamoDB Streams ja ativo")

except Exception as e:
    print("Erro DynamoDB Streams:", e)
    log_step("DynamoDB Streams", "Ativar stream NEW_IMAGE na tabela")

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
        raise Exception("lambda_function.py nao encontrado")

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

        print(" Lambda ja existe")
        print("Atualizando codigo da Lambda...")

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
                    raise Exception("SNS nao criado")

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
                            "TABLE_NAME": TABLE_NAME,
                            "RAW_STREAM_NAME": RAW_STREAM_NAME,
                            "ENRICHED_STREAM_NAME": ENRICHED_STREAM_NAME
                        }
                    }
                )

                print(" Lambda criada")

            except Exception as e:
                print("Erro Lambda:", e)
                log_step("Lambda", "Criar funcao manualmente no console")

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

        print(" Event source mapping encontrado")

        # Se estiver desabilitado -> reativa
        if existing_mapping["State"] != "Enabled":

            lambda_client.update_event_source_mapping(
                UUID=existing_mapping["UUID"],
                Enabled=True
            )

            print(" Mapping reativado")

        else:
            print(" Mapping ja ativo")

    # =========================================
    # SE NAO EXISTE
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

try:
    enriched_stream_arn = kinesis.describe_stream(
        StreamName=ENRICHED_STREAM_NAME
    )["StreamDescription"]["StreamARN"]

    mappings = lambda_client.list_event_source_mappings(
        FunctionName=FUNCTION_NAME
    )["EventSourceMappings"]

    for mapping in mappings:
        event_source_arn = mapping.get("EventSourceArn", "")
        is_kinesis_mapping = ":stream/" in event_source_arn
        is_not_enriched = event_source_arn != enriched_stream_arn

        if is_kinesis_mapping and is_not_enriched and mapping["State"] == "Enabled":
            lambda_client.update_event_source_mapping(
                UUID=mapping["UUID"],
                Enabled=False
            )
            print(" Mapping Kinesis antigo desabilitado:", event_source_arn)

except Exception as e:
    print("Erro ao desabilitar mappings antigos:", e)

# =========================================
# WEBSOCKET DASHBOARD (DYNAMODB STREAM -> WS)
# =========================================

print("\n=== WEBSOCKET DASHBOARD ===\n")

ws_api_url = None

try:
    tables = dynamodb.list_tables()["TableNames"]

    if CONNECTIONS_TABLE not in tables:
        print("Criando tabela de conexoes WebSocket...")

        dynamodb.create_table(
            TableName=CONNECTIONS_TABLE,
            KeySchema=[
                {"AttributeName": "connection_id", "KeyType": "HASH"}
            ],
            AttributeDefinitions=[
                {"AttributeName": "connection_id", "AttributeType": "S"}
            ],
            BillingMode="PAY_PER_REQUEST"
        )

        waiter = dynamodb.get_waiter("table_exists")
        waiter.wait(TableName=CONNECTIONS_TABLE)
        print(" Tabela de conexoes criada")
    else:
        print(" Tabela de conexoes ja existe")

    connection_lambda = lambda_client.get_function(
        FunctionName=FUNCTION_NAME
    )["Configuration"]

    api_id = None
    next_token = None

    while True:
        kwargs = {}
        if next_token:
            kwargs["NextToken"] = next_token

        apis_response = apigatewayv2.get_apis(**kwargs)

        for api in apis_response.get("Items", []):
            if api.get("Name") == WS_API_NAME:
                api_id = api["ApiId"]
                break

        if api_id or "NextToken" not in apis_response:
            break

        next_token = apis_response["NextToken"]

    if not api_id:
        api_response = apigatewayv2.create_api(
            Name=WS_API_NAME,
            ProtocolType="WEBSOCKET",
            RouteSelectionExpression="$request.body.action"
        )
        api_id = api_response["ApiId"]
        print(" WebSocket API criada")
    else:
        print(" WebSocket API ja existe")

    integration_uri = (
        f"arn:aws:apigateway:{region}:lambda:path/2015-03-31/"
        f"functions/{connection_lambda['FunctionArn']}/invocations"
    )

    integrations = apigatewayv2.get_integrations(ApiId=api_id).get("Items", [])
    connection_integration = next(
        (
            item for item in integrations
            if item.get("IntegrationUri") == integration_uri
        ),
        None
    )

    if connection_integration:
        integration_id = connection_integration["IntegrationId"]
    else:
        integration_response = apigatewayv2.create_integration(
            ApiId=api_id,
            IntegrationType="AWS_PROXY",
            IntegrationUri=integration_uri
        )
        integration_id = integration_response["IntegrationId"]

    routes = apigatewayv2.get_routes(ApiId=api_id).get("Items", [])
    existing_routes = {route["RouteKey"]: route for route in routes}

    for route_key in ["$connect", "$disconnect", "$default"]:
        if route_key not in existing_routes:
            apigatewayv2.create_route(
                ApiId=api_id,
                RouteKey=route_key,
                Target=f"integrations/{integration_id}"
            )

    stages = apigatewayv2.get_stages(ApiId=api_id).get("Items", [])
    existing_stage = next(
        (stage for stage in stages if stage.get("StageName") == WS_STAGE_NAME),
        None
    )

    if existing_stage:
        apigatewayv2.update_stage(
            ApiId=api_id,
            StageName=WS_STAGE_NAME,
            AutoDeploy=True
        )
    else:
        apigatewayv2.create_stage(
            ApiId=api_id,
            StageName=WS_STAGE_NAME,
            AutoDeploy=True
        )

    add_lambda_permission(
        FUNCTION_NAME,
        "AllowWebSocketApiInvoke",
        "apigateway.amazonaws.com",
        f"arn:aws:execute-api:{region}:{ACCOUNT_ID}:{api_id}/*"
    )

    ws_api_url = f"wss://{api_id}.execute-api.{region}.amazonaws.com/{WS_STAGE_NAME}"
    ws_management_endpoint = f"https://{api_id}.execute-api.{region}.amazonaws.com/{WS_STAGE_NAME}"

    lambda_client.update_function_configuration(
        FunctionName=FUNCTION_NAME,
        Environment={
            "Variables": {
                "CONNECTIONS_TABLE": CONNECTIONS_TABLE,
                "TABLE_NAME": TABLE_NAME,
                "TOPIC_ARN": topic_arn or "",
                "RAW_STREAM_NAME": RAW_STREAM_NAME,
                "ENRICHED_STREAM_NAME": ENRICHED_STREAM_NAME,
                "WS_API_ENDPOINT": ws_management_endpoint
            }
        },
        Timeout=30
    )

    waiter = lambda_client.get_waiter("function_updated")
    waiter.wait(FunctionName=FUNCTION_NAME)

    table_description = dynamodb.describe_table(TableName=TABLE_NAME)["Table"]
    ddb_stream_arn = table_description.get("LatestStreamArn")

    if not ddb_stream_arn:
        raise Exception("LatestStreamArn nao encontrado; verifique se o DynamoDB Stream esta ativo")

    mappings = lambda_client.list_event_source_mappings(
        FunctionName=FUNCTION_NAME
    )["EventSourceMappings"]

    existing_mapping = next(
        (
            m for m in mappings
            if m.get("EventSourceArn") == ddb_stream_arn
        ),
        None
    )

    if existing_mapping:
        if existing_mapping["State"] != "Enabled":
            lambda_client.update_event_source_mapping(
                UUID=existing_mapping["UUID"],
                Enabled=True
            )

        if existing_mapping.get("BatchSize") != DDB_STREAM_BATCH_SIZE:
            lambda_client.update_event_source_mapping(
                UUID=existing_mapping["UUID"],
                BatchSize=DDB_STREAM_BATCH_SIZE
            )

        print(" Mapping DynamoDB Stream -> Lambda ja existe")
    else:
        lambda_client.create_event_source_mapping(
            EventSourceArn=ddb_stream_arn,
            FunctionName=FUNCTION_NAME,
            StartingPosition="LATEST",
            BatchSize=DDB_STREAM_BATCH_SIZE,
            Enabled=True
        )
        print(" Mapping DynamoDB Stream -> Lambda criado")

    upsert_env_value("WS_API_URL", ws_api_url)
    print("WS_API_URL=", ws_api_url)
    print(" WS_API_URL salva no .env")

except Exception as e:
    print("Erro WebSocket Dashboard:", e)
    traceback.print_exc()
    log_step("WebSocket Dashboard", "Criar WebSocket API, Lambdas e mapping do DynamoDB Stream")

# FINAL REPORT

print("\n==============================")
print("FINAL")
print("==============================\n")

if not manual_steps:
    print(" Infra criada 100% automaticamente!")
else:
    print(" Alguns passos precisam de atencao:\n")

    for i, step in enumerate(manual_steps, 1):
        print(f"{i}. [{step['service']}] {step['message']}")

print("\nFim.")
