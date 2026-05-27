# Fraud Detection System

Sistema de deteccao de fraudes em tempo quase real usando AWS Kinesis, Lambda, DynamoDB, SNS, WebSocket API e um dashboard Flask local.

O projeto simula transacoes financeiras, aplica regras de risco, persiste os resultados e exibe metricas operacionais em um painel web. Quando uma transacao e marcada como fraude, o fluxo tambem publica alertas via SNS.

## Arquitetura

```text
producer.py
  -> Kinesis raw-transactions
  -> streaming/local_enricher.py ou streaming/flink_fraud_app.py
  -> Kinesis enriched-transactions
  -> Lambda fraud-processor
  -> DynamoDB fraud-transactions
  -> SNS fraud-alert-topic
  -> DynamoDB Stream
  -> WebSocket API
  -> dashboard.py
```

## Principais recursos

- Geracao continua de transacoes ficticias com `producer.py`.
- Enriquecimento das transacoes com score de risco, motivos e flag de fraude.
- Processamento serverless com Lambda.
- Persistencia das transacoes no DynamoDB.
- Alertas por e-mail via SNS para transacoes fraudulentas.
- Dashboard Flask com metricas gerais e atualizacao via WebSocket.
- Script PowerShell para subir a esteira local em janelas separadas.

## Estrutura do projeto

```text
.
├── dashboard.py                    # Dashboard Flask
├── producer.py                     # Gerador de transacoes para o Kinesis
├── limpar_dynamo.py                # Limpa os itens da tabela sem excluir a tabela
├── run_pipeline.ps1                # Orquestra setup, limpeza e execucao local
├── infra/
│   ├── create_infra.py             # Cria/atualiza recursos AWS
│   └── destroy_infra.py            # Remove parte da infraestrutura
├── lambda_functions/
│   └── lambda_function.py          # Handler Lambda para Kinesis, DynamoDB Stream e WebSocket
└── streaming/
    ├── fraud_detection.py          # Regras de deteccao de fraude
    ├── local_enricher.py           # Enriquecedor local via Kinesis
    └── flink_fraud_app.py          # Alternativa de enriquecimento com Apache Flink
```

## Pre-requisitos

- Python 3.11 ou superior.
- Conta AWS com credenciais configuradas localmente.
- Permissoes para Kinesis, DynamoDB, Lambda, SNS, API Gateway e IAM role usada no projeto.
- PowerShell, caso use o script `run_pipeline.ps1`.

## Configuracao

Crie um arquivo `.env` na raiz do projeto:

```env
AWS_DEFAULT_REGION=us-east-1
RAW_STREAM_NAME=raw-transactions
ENRICHED_STREAM_NAME=enriched-transactions
TABLE_NAME=fraud-transactions
EMAIL_ALERT=seu-email@exemplo.com
WS_API_URL=
```

Instale as dependencias:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## Provisionamento da infraestrutura

Execute:

```powershell
python infra/create_infra.py
```

Esse script cria ou atualiza:

- Streams Kinesis `raw-transactions` e `enriched-transactions`.
- Tabela DynamoDB `fraud-transactions`.
- Topico SNS `fraud-alert-topic`.
- Lambda `fraud-processor`.
- API WebSocket para atualizacao em tempo real do dashboard.
- Variavel `WS_API_URL` no `.env`.

Se `EMAIL_ALERT` estiver configurado, confirme a inscricao recebida por e-mail para ativar os alertas SNS.

## Execucao local

Para criar/atualizar a infraestrutura e iniciar o pipeline local:

```powershell
.\run_pipeline.ps1 -Setup
```

Para limpar a tabela DynamoDB antes de iniciar:

```powershell
.\run_pipeline.ps1 -Clean
```

Para executar tudo depois da infraestrutura ja estar criada:

```powershell
.\run_pipeline.ps1
```

O dashboard fica disponivel em:

```text
http://localhost:5000
```

## Execucao manual

Tambem e possivel iniciar cada parte separadamente:

```powershell
python dashboard.py
python streaming/local_enricher.py
python producer.py
```

## Regras de fraude

As regras ficam em `streaming/fraud_detection.py`:

- Valores acima de determinados limites aumentam o score de risco.
- Paises de risco alto ou medio adicionam peso ao score.
- Valores altos vindos de paises de alto risco recebem penalidade adicional.
- Transacoes com score maior ou igual a `60` sao marcadas como fraude.

## Limpeza de dados

Para apagar os itens da tabela sem remover a infraestrutura:

```powershell
python limpar_dynamo.py
```

## Remocao de infraestrutura

O projeto inclui `infra/destroy_infra.py`, mas revise o script antes de usar em ambientes reais. Ele remove recursos AWS e algumas remocoes estao comentadas por seguranca.

```powershell
python infra/destroy_infra.py
```

## Observacoes de seguranca

- Nunca versione o arquivo `.env`.
- Revise o `ACCOUNT_ID` e a `ROLE_ARN` em `infra/create_infra.py` antes de usar em outra conta AWS.
- O projeto foi pensado para ambiente de laboratorio e demonstracao; antes de producao, adicione IaC formal, logs estruturados, testes automatizados, limites de custo e politicas IAM com menor privilegio.
