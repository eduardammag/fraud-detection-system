HIGH_RISK_COUNTRIES = {"RU", "CN"}
MEDIUM_RISK_COUNTRIES = {"BR", "MX", "AR", "ZA", "EG"}


def detect_fraud(transaction):
    amount = float(transaction.get("amount", 0))
    country = transaction.get("country", "")

    score = 0
    reasons = []

    if amount >= 90000:
        score += 70
        reasons.append("very_high_amount")
    elif amount >= 60000:
        score += 45
        reasons.append("high_amount")
    elif amount >= 30000:
        score += 20
        reasons.append("medium_amount")

    if country in HIGH_RISK_COUNTRIES:
        score += 25
        reasons.append("high_risk_country")
    elif country in MEDIUM_RISK_COUNTRIES:
        score += 10
        reasons.append("medium_risk_country")

    if amount >= 50000 and country in HIGH_RISK_COUNTRIES:
        score += 20
        reasons.append("high_amount_from_high_risk_country")

    score = min(score, 100)

    enriched = dict(transaction)
    enriched["risk_score"] = score
    enriched["fraud_reasons"] = reasons
    enriched["fraud"] = score >= 60

    return enriched
