from flask import Flask, render_template_string
import boto3
import pandas as pd
import os
from dotenv import load_dotenv
from decimal import Decimal
import webbrowser
from threading import Timer
# =========================================================
# CONFIG
# =========================================================

load_dotenv()

app = Flask(__name__)

TABLE_NAME = os.getenv("TABLE_NAME", "fraud-transactions")
WS_API_URL = os.getenv("WS_API_URL", "")

dynamodb = boto3.resource(
    "dynamodb",
    region_name=os.getenv("AWS_DEFAULT_REGION", "us-east-1")
)

table = dynamodb.Table(TABLE_NAME)

# =========================================================
# HTML TEMPLATE
# =========================================================

HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>Fraud Detection Dashboard</title>

    <style>

        body {
            font-family: Arial;
            background: #0f172a;
            color: white;
            padding: 30px;
        }

        h1 {
            color: #38bdf8;
        }

        .cards {
            display: flex;
            gap: 20px;
            margin-bottom: 30px;
            flex-wrap: wrap;
        }

        .card {
            background: #1e293b;
            padding: 20px;
            border-radius: 12px;
            min-width: 220px;
            box-shadow: 0px 4px 10px rgba(0,0,0,0.3);
        }

        .card h2 {
            margin: 0;
            font-size: 18px;
            color: #94a3b8;
        }

        .card p {
            font-size: 32px;
            margin-top: 10px;
            font-weight: bold;
        }

        table {
            width: 100%;
            border-collapse: collapse;
            background: #1e293b;
            border-radius: 10px;
            overflow: hidden;
        }

        th {
            background: #334155;
            padding: 12px;
            text-align: left;
        }

        td {
            padding: 12px;
            border-top: 1px solid #475569;
        }

        tr:hover {
            background: #334155;
        }

        .fraud {
            color: #ef4444;
            font-weight: bold;
        }

        .normal {
            color: #22c55e;
            font-weight: bold;
        }

    </style>
</head>

<body>

    <h1>🚨 Fraud Detection Dashboard</h1>

    <div class="cards">

        <div class="card">
            <h2>Total Transactions</h2>
            <p id="total">{{ total }}</p>
        </div>

        <div class="card">
            <h2>Total Frauds</h2>
            <p id="frauds">{{ frauds }}</p>
        </div>

        <div class="card">
            <h2>Fraud Rate</h2>
            <p id="fraud-rate">{{ fraud_rate }}%</p>
        </div>

        <div class="card">
            <h2>Total Volume</h2>
            <p id="total-amount">${{ total_amount }}</p>
        </div>

    </div>

    <h2>Latest Transactions</h2>

    <table>
        <thead>
        <tr>
            <th>Transaction ID</th>
            <th>User</th>
            <th>Country</th>
            <th>Amount</th>
            <th>Risk Score</th>
            <th>Reasons</th>
            <th>Fraud</th>
        </tr>
        </thead>

        <tbody id="transactions-body">

        {% for row in rows %}

        <tr>
            <td>{{ row.transaction_id }}</td>
            <td>{{ row.user }}</td>
            <td>{{ row.country }}</td>
            <td>${{ row.amount }}</td>
            <td>{{ row.risk_score }}</td>
            <td>{{ row.fraud_reasons | join(", ") }}</td>

            {% if row.fraud %}
                <td class="fraud">YES 🚨</td>
            {% else %}
                <td class="normal">NO ✅</td>
            {% endif %}

        </tr>

        {% endfor %}

        </tbody>
    </table>

    <script>
        const WS_API_URL = "{{ ws_url }}";
        const wsStatus = document.createElement("div");
        wsStatus.style.color = "#94a3b8";
        wsStatus.style.marginBottom = "20px";
        wsStatus.textContent = "WebSocket: conectando...";
        document.body.insertBefore(wsStatus, document.querySelector(".cards"));

        const tbody = document.getElementById("transactions-body");
        const totalEl = document.getElementById("total");
        const fraudsEl = document.getElementById("frauds");
        const fraudRateEl = document.getElementById("fraud-rate");
        const totalAmountEl = document.getElementById("total-amount");

        let total = Number("{{ total }}");
        let frauds = Number("{{ frauds }}");
        let totalAmount = Number("{{ total_amount }}");

        function updateCards(transaction) {
            const amount = Number(transaction.amount || 0);
            const isFraud = Boolean(transaction.fraud);

            total += 1;
            totalAmount += amount;

            if (isFraud) {
                frauds += 1;
            }

            totalEl.textContent = total;
            fraudsEl.textContent = frauds;
            fraudRateEl.textContent = total ? ((frauds / total) * 100).toFixed(2) + "%" : "0%";
            totalAmountEl.textContent = "$" + totalAmount.toFixed(2);
        }

        function prependTransaction(transaction) {
            const row = document.createElement("tr");
            const isFraud = Boolean(transaction.fraud);

            row.innerHTML = `
                <td>${transaction.transaction_id || ""}</td>
                <td>${transaction.user || ""}</td>
                <td>${transaction.country || ""}</td>
                <td>$${transaction.amount || 0}</td>
                <td>${transaction.risk_score || 0}</td>
                <td>${(transaction.fraud_reasons || []).join(", ")}</td>
                <td class="${isFraud ? "fraud" : "normal"}">${isFraud ? "YES" : "NO"}</td>
            `;

            tbody.prepend(row);

            while (tbody.children.length > 20) {
                tbody.removeChild(tbody.lastElementChild);
            }
        }

        function connectWebSocket() {
            if (!WS_API_URL) {
                wsStatus.textContent = "WebSocket: WS_API_URL nao configurada";
                return;
            }

            const socket = new WebSocket(WS_API_URL);

            socket.onopen = () => {
                wsStatus.textContent = "WebSocket: conectado";
            };

            socket.onclose = () => {
                wsStatus.textContent = "WebSocket: desconectado, reconectando...";
                setTimeout(connectWebSocket, 2000);
            };

            socket.onerror = () => {
                wsStatus.textContent = "WebSocket: erro";
            };

            socket.onmessage = (event) => {
                const message = JSON.parse(event.data);

                if (message.type !== "transaction") {
                    return;
                }

                updateCards(message.transaction);
                prependTransaction(message.transaction);
            };
        }

        connectWebSocket();
    </script>
</body>
</html>
"""

# =========================================================
# HELPERS
# =========================================================

def decimal_to_float(x):

    if isinstance(x, Decimal):
        return float(x)

    return x

# =========================================================
# ROUTE
# =========================================================

@app.route("/")

def dashboard():
    response = table.scan()
    items = response.get("Items", [])

    # -----------------------------------------
    # NORMALIZAÇÃO
    # -----------------------------------------

    normalized = []
    for item in items:
        normalized.append({
            "transaction_id": item.get("transaction_id", ""),
            "user": item.get("user", ""),
            "country": item.get("country", ""),
            "amount": decimal_to_float(item.get("amount", 0)),
            "fraud": item.get("fraud", False),
            "risk_score": decimal_to_float(item.get("risk_score", 0)),
            "fraud_reasons": item.get("fraud_reasons", [])
        })

    df = pd.DataFrame(normalized)

    # -----------------------------------------
    # MÉTRICAS
    # -----------------------------------------

    total = len(df)
    frauds = 0
    fraud_rate = 0
    total_amount = 0
    if total > 0:
        frauds = int(df["fraud"].sum())
        fraud_rate = round((frauds / total) * 100, 2)
        total_amount = round(df["amount"].sum(), 2)

    # -----------------------------------------
    # ÚLTIMAS TRANSAÇÕES
    # -----------------------------------------

    latest_rows = normalized[-20:][::-1]

    return render_template_string(
        HTML,
        total=total,
        frauds=frauds,
        fraud_rate=fraud_rate,
        total_amount=total_amount,
        rows=latest_rows,
        ws_url=WS_API_URL
    )

# =========================================================
# MAIN
# =========================================================

if __name__ == "__main__":
    print("TABLE:", TABLE_NAME)
    Timer(1, lambda: webbrowser.open("http://localhost:5000")).start()
    app.run(
        host="0.0.0.0",
        port=5000,
        debug=True,
        use_reloader=False
    )
