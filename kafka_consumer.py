import os
from dotenv import load_dotenv

from kafka import KafkaConsumer
import json
from datetime import datetime
import math
import requests
from fraud_persistence import save_fraud_prediction, update_transaction_status

load_dotenv()

consumer = KafkaConsumer(
    os.getenv("TRANSACTION_TOPIC", "transactions"),
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    # bootstrap_servers="host.docker.internal:9092",

    # value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    value_deserializer=lambda v: json.loads(v.decode("utf-8")) if v else None,

    auto_offset_reset="earliest",
    # "Start reading from the beginning of the topic"

    enable_auto_commit=True,
    # group_id="fraud-consumer-group-debug-1"
    group_id="fraud-consumer-group-debug-2",
)

# To read the data
# Just to see what the consumer object is
print(consumer)

# To see what each message contains
for message in consumer:
    print("Raw message object:", message)
    print("Message value:", message.value)
    print("Offset:", message.offset)
    print("Partition:", message.partition)
    break  # stop after first message for understanding

# for message in consumer:
#     event = message.value
#
#     # STEP 1: basic event validation
#     if event.get("event_type") != "TRANSACTION_CREATED":
#         print("Skipping unknown event type:", event.get("event_type"))
#         continue
#
#     if event.get("schema_version") != 1:
#         print("Skipping unsupported schema version:", event.get("schema_version"))

for message in consumer:
    event = message.value

    if event is None:
        continue

    if event.get("event_type") != "TRANSACTION_CREATED":
        print("Skipping unknown event type:", event.get("event_type"))
        continue

    print("Valid transaction event received:", event)

    # STEP 2: feature engineering
    txn_time = datetime.fromisoformat(event["transaction_time"])
    txn_hour = txn_time.hour

    is_night_txn = 1 if txn_hour >= 22 or txn_hour <= 5 else 0
    amount_log = math.log1p(event["amount"])

    features = {
        "transaction_id": event["transaction_id"],
        "sender_user_id": event["sender_user_id"],
        "amount": event["amount"],
        "txn_hour": txn_hour,
        "is_night_txn": is_night_txn,
        "amount_log": amount_log,
    }

    print("Engineered features:", features)

    # STEP 3: call ML prediction API
    try:
        response = requests.post(
            os.getenv("ML_SERVICE_URL", "http://127.0.0.1:8001/predict"),
            json=features,
            timeout=2,
        )

        if response.status_code == 200:
            prediction = response.json()
            print("Fraud prediction result:", prediction)

            save_fraud_prediction(
                transaction_id=features["transaction_id"],
                fraud_probability=prediction["fraud_probability"],
                risk_level=prediction["risk_level"],
                decision=prediction["decision"],
            )

            update_transaction_status(
                transaction_id=features["transaction_id"],
                decision=prediction["decision"],
            )
        else:
            print("ML API error:", response.status_code, response.text)

    except Exception as e:
        print("Failed to call ML service:", str(e))
