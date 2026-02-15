# UPI Fraud Detection Kafka Project

Real-time UPI transaction monitoring and fraud detection system using FastAPI, Kafka, MySQL, and a trained ML model.

## Project Overview

This project simulates an NPCI-style payment fraud pipeline where:

1. A transaction is created through an API.
2. The transaction is stored in MySQL with `PROCESSING` status.
3. A Kafka event is published.
4. Kafka consumer reads the event and engineers features.
5. Consumer calls ML prediction API.
6. Fraud result is saved in DB.
7. Transaction status is updated to `COMPLETED` or `FAILED`.

This architecture separates transaction ingestion and fraud decisioning, which is closer to real-world payment systems.

## Tech Stack

- Python
- FastAPI
- Kafka (`kafka-python`)
- MySQL (`mysql-connector-python`)
- Pandas
- Scikit-learn
- Joblib
- python-dotenv

## Repository Structure

```text
.
├── app_db.py
├── transaction_service.py
├── Kafka_producer.py
├── kafka_consumer.py
├── ml_service.py
├── fraud_persistence.py
├── random_forest_fraud_model_v1.joblib
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md

Client
  -> FastAPI Transaction Service (/transaction)
    -> MySQL (insert transaction: PROCESSING)
    -> Kafka topic: transactions
      -> Kafka Consumer
        -> Feature engineering
        -> ML Service (/predict)
          -> fraud_probability + risk_level + decision
        -> MySQL (save fraud prediction)
        -> MySQL (update transaction status)

Database Tables Used
users
transactions
fraud_predictions
Expected status lifecycle:

Initial: PROCESSING
Final: COMPLETED (ALLOW/FLAG) or FAILED (BLOCK)

Setup Instructions
1) Clone Repository
git clone https://github.com/yash158mhatre/upi-fraud-detection-kafka-project.git
cd upi-fraud-detection-kafka-project
2) Install Dependencies
pip install -r requirements.txt
3) Configure Environment
Create .env file in project root (use .env.example as template):

DB_HOST=localhost
DB_USER=root
DB_PASSWORD=your_password_here
DB_NAME=ml_project

KAFKA_BOOTSTRAP_SERVERS=localhost:9092
TRANSACTION_TOPIC=transactions
ML_SERVICE_URL=http://127.0.0.1:8001/predict
Important:

Do not commit .env.
.env.example is safe for GitHub.
4) Start Required Services
You need:

MySQL running locally
Kafka broker running at localhost (line 9092)
Topic transactions created
5) Run Application Services
Open 3 terminals in project folder.

Terminal 1: ML Service

uvicorn ml_service:app --reload --port 8001
Terminal 2: Transaction Service

uvicorn transaction_service:app --reload --port 8000
Terminal 3: Kafka Consumer

python kafka_consumer.py
API Endpoints
Health Check
GET /

Response:

{
  "status": "DB connection successful"
}
Create Transaction
POST /transaction

Request body:

{
  "sender_upi_id": "a@upi",
  "receiver_upi_id": "b@upi",
  "amount": 5000
}
Response:

{
  "transaction_id": 123,
  "status": "PROCESSING",
  "message": "Transaction stored successfully"
}
Get Transaction History
GET /transactions/{upi_id}

Example:
GET /transactions/a@upi

ML Decision Logic
ml_service.py returns:

fraud_probability (0 to 1)
risk_level:
LOW if < 0.30
MEDIUM if 0.30 to < 0.70
HIGH if >= 0.70
decision:
ALLOW
FLAG
BLOCK
Consumer maps decision to transaction status:

BLOCK -> FAILED
ALLOW / FLAG -> COMPLETED
Security Notes
No hardcoded DB password in code.
Configuration loaded from environment variables.
.env is ignored by .gitignore.
Public repo includes only .env.example placeholder values.
Future Improvements


Add schema validation for Kafka events.
Add structured logging and monitoring.
Add unit and integration tests.
Add production deployment setup.

