from datetime import datetime
from app_db import get_db_connection


def save_fraud_prediction(
    transaction_id: int,
    fraud_probability: float,
    risk_level: str,
    decision: str
):
    """
    Persist fraud prediction result for a transaction.
    """
    conn = get_db_connection()
    cursor = conn.cursor()

    cursor.execute(
        """
        INSERT INTO fraud_predictions
        (TRANSACTION_ID, FRAUD_PROBABILITY, RISK_LEVEL, DECISION, PREDICTION_TIME)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (
            transaction_id,
            fraud_probability,
            risk_level,
            decision,
            datetime.utcnow(),
        ),
    )

    conn.commit()
    conn.close()


# update the transaction status based on the fraud probability
def update_transaction_status(transaction_id: int, decision: str):
    """
    Update transaction status based on fraud decision.
    """
    if decision == "BLOCK":
        new_status = "FAILED"
    else:
        new_status = "COMPLETED"

    conn = get_db_connection()
    cursor = conn.cursor()

    cursor.execute(
        """
        UPDATE transactions
        SET STATUS = %s
        WHERE TRANSACTION_ID = %s
        """,
        (new_status, transaction_id),
    )

    conn.commit()
    conn.close()
