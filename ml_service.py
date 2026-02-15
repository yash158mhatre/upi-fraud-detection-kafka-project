# Run: uvicorn ml_service:app --reload --port 8001

from fastapi import FastAPI
from pydantic import BaseModel
import joblib
import pandas as pd

# -----------------------------
# Load model & features
# -----------------------------
model = joblib.load("random_forest_fraud_model_v1.joblib")

feature_cols = [
    "amount",
    "txn_hour",
    "is_night_txn",
    "amount_log",
    "sender_user_id",
    "transaction_id",
]

# -----------------------------
# FastAPI app
# -----------------------------
app = FastAPI(title="UPI Fraud Detection API")

# -----------------------------
# Input schema
# -----------------------------
class TransactionInput(BaseModel):
    amount: float
    txn_hour: int
    is_night_txn: int
    amount_log: float
    sender_user_id: int
    transaction_id: int


# -----------------------------
# Risk & decision logic
# -----------------------------
def risk_decision(prob):
    if prob < 0.30:
        return "LOW", "ALLOW"
    elif prob < 0.70:
        return "MEDIUM", "FLAG"
    else:
        return "HIGH", "BLOCK"


# -----------------------------
# Prediction endpoint
# -----------------------------
@app.post("/predict")
def predict_fraud(txn: TransactionInput):
    # Convert input to DataFrame
    input_df = pd.DataFrame([txn.model_dump()])[feature_cols]

    # Predict probability
    fraud_prob = model.predict_proba(input_df)[0][1]

    # Business decision
    risk, decision = risk_decision(fraud_prob)

    return {
        "fraud_probability": round(fraud_prob, 4),
        "risk_level": risk,
        "decision": decision,
    }
