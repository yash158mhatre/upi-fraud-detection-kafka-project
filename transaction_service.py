# Run: uvicorn transaction_service:app --reload --port 8000

from fastapi import FastAPI
from pydantic import BaseModel
from datetime import datetime

from app_db import get_db_connection
from Kafka_producer import send_transaction_event


class TransactionRequest(BaseModel):
    sender_upi_id: str
    receiver_upi_id: str
    amount: float


app = FastAPI()


@app.get("/")
def health_check():
    conn = get_db_connection()
    conn.close()
    return {"status": "DB connection successful"}


@app.get("/transactions/{upi_id}")
def get_transaction_history(upi_id: str):
    conn = get_db_connection()
    cursor = conn.cursor(dictionary=True)

    # get user_id from upi
    cursor.execute(
        "SELECT USER_ID FROM users WHERE UPI_ID = %s",
        (upi_id,),
    )
    user = cursor.fetchone()

    if user is None:
        conn.close()
        return {"error": "UPI ID not found"}

    user_id = user["USER_ID"]

    # fetch transactions where user is sender or receiver
    cursor.execute(
        """
        SELECT
            TRANSACTION_ID,
            SENDER_USER_ID,
            RECEIVER_USER_ID,
            AMOUNT,
            STATUS,
            TIME_OF_TRANSACTION
        FROM transactions
        WHERE SENDER_USER_ID = %s OR RECEIVER_USER_ID = %s
        ORDER BY TIME_OF_TRANSACTION DESC
        """,
        (user_id, user_id),
    )

    transactions = cursor.fetchall()
    conn.close()

    return {
        "upi_id": upi_id,
        "transactions": transactions,
    }


@app.post("/transaction")
def create_transaction(transaction_data: TransactionRequest):
    sender_upi = transaction_data.sender_upi_id
    receiver_upi = transaction_data.receiver_upi_id
    amount = transaction_data.amount

    # basic validation
    if not sender_upi or not receiver_upi or amount is None:
        return {"error": "Missing required fields"}

    conn = get_db_connection()
    cursor = conn.cursor()

    # fetch sender user_id
    cursor.execute(
        "SELECT USER_ID FROM users WHERE UPI_ID = %s",
        (sender_upi,),
    )
    sender = cursor.fetchone()

    if sender is None:
        conn.close()
        return {"error": "Sender UPI ID not found"}

    # fetch receiver user_id
    cursor.execute(
        "SELECT USER_ID FROM users WHERE UPI_ID = %s",
        (receiver_upi,),
    )
    receiver = cursor.fetchone()

    if receiver is None:
        conn.close()
        return {"error": "Receiver UPI ID not found"}

    # extract actual IDs from tuples
    sender_user_id = sender[0]
    receiver_user_id = receiver[0]

    # insert transaction
    cursor.execute(
        """
        INSERT INTO transactions
        (SENDER_USER_ID, RECEIVER_USER_ID, AMOUNT, STATUS, TIME_OF_TRANSACTION)
        VALUES (%s, %s, %s, %s, NOW())
        """,
        (sender_user_id, receiver_user_id, amount, "PROCESSING"),
    )

    conn.commit()
    transaction_id = cursor.lastrowid

    send_transaction_event(
        transaction_id=transaction_id,
        sender_user_id=sender_user_id,
        receiver_user_id=receiver_user_id,
        amount=amount,
        transaction_time=datetime.utcnow().isoformat(),
    )

    conn.close()

    return {
        "transaction_id": transaction_id,
        "status": "PROCESSING",
        "message": "Transaction stored successfully",
    }
