from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import os
import json
import pandas as pd

default_args = {
    "owner": "isitha",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

def generate_reconciliation_report():
    valid_path = "/opt/airflow/data/validated_transactions"
    fraud_path = "/opt/airflow/data/fraud_alerts"
    report_path = f"/opt/airflow/reports/reconciliation_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    records = []
    fraud_records = []

    for root, dirs, files in os.walk(valid_path):
        for file in files:
            if file.endswith(".json"):
                with open(os.path.join(root, file), "r") as f:
                    for line in f:
                        records.append(json.loads(line))

    for root, dirs, files in os.walk(fraud_path):
        for file in files:
            if file.endswith(".json"):
                with open(os.path.join(root, file), "r") as f:
                    for line in f:
                        fraud_records.append(json.loads(line))

    total_validated_amount = sum(r["amount"] for r in records)
    total_fraud_amount = sum(r["amount"] for r in fraud_records)
    total_ingress_amount = total_validated_amount + total_fraud_amount

    df = pd.DataFrame([{
        "total_ingress_amount": total_ingress_amount,
        "validated_amount": total_validated_amount,
        "fraud_amount": total_fraud_amount,
        "validated_transactions": len(records),
        "fraud_transactions": len(fraud_records),
        "generated_at": datetime.now()
    }])

    df.to_csv(report_path, index=False)

with DAG(
    dag_id="fintech_reconciliation_report",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval="0 */6 * * *",
    catchup=False
) as dag:

    report_task = PythonOperator(
        task_id="generate_reconciliation_report",
        python_callable=generate_reconciliation_report
    )