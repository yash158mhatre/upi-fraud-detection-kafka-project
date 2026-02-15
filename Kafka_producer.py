import os
from dotenv import load_dotenv

from kafka import KafkaProducer
import json
import uuid
from datetime import datetime

load_dotenv()

producer = KafkaProducer(
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


def send_transaction_event(
    transaction_id,
    sender_user_id,
    receiver_user_id,
    amount,
    transaction_time
):
    event = {
        "event_type": "TRANSACTION_CREATED",
        "schema_version": 1,
        "source": "fastapi-transaction-service",

        "event_id": str(uuid.uuid4()),
        "event_time": datetime.utcnow().isoformat(),

        "transaction_id": transaction_id,
        "sender_user_id": sender_user_id,
        "receiver_user_id": receiver_user_id,
        "amount": amount,
        "transaction_time": transaction_time
    }

    producer.send(os.getenv("TRANSACTION_TOPIC", "transactions"), event)
    print("Kafka event sent:", event)

    # producer.flush()
