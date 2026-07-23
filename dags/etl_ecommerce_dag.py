from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from orchestrator import (
    task_extract,
    task_transform,
    task_validate,
    task_load,
    task_report,
    task_notify,
)

default_args = {
    "owner": "Briliant Priscilla",
    "depends_on_past": False,
    "email": ["briliantpriscilla30@gmail.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="etl_ecommerce_daily",
    default_args=default_args,
    description="Daily ETL Pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="0 6 * * *", # Jalan setiap hari jam 6 pagi[cite: 1]
    catchup=False,
    tags=["etl", "ecommerce"],
) as dag:

    start = EmptyOperator(task_id="start")

    # 1. Extract: Mengembalikan DataFrame. Airflow akan otomatis menyimpannya ke XCom.
    extract = PythonOperator(
        task_id="extract",
        python_callable=task_extract
    )

    # 2. Transform: Mengambil output 'extract' dari XCom menggunakan templates_dict/ti.xcom_pull
    transform = PythonOperator(
        task_id="transform",
        python_callable=lambda ti: task_transform(ti.xcom_pull(task_ids="extract"))
    )

    # 3. Validate: Mengambil output 'transform' dari XCom
    validate = PythonOperator(
        task_id="validate",
        python_callable=lambda ti: task_validate(ti.xcom_pull(task_ids="transform"))
    )

    # 4. Load: Mengambil data tervalidasi dari XCom, lalu menyimpannya ke CSV
    load = PythonOperator(
        task_id="load",
        python_callable=lambda ti: task_load(ti.xcom_pull(task_ids="validate"))
    )

    # 5. Report: Mengambil data dari XCom untuk dibuatkan summary report-nya
    report = PythonOperator(
        task_id="report",
        python_callable=lambda ti: task_report(ti.xcom_pull(task_ids="validate"))
    )

    # 6. Notify: Mengambil hasil 'summary' dari XCom task report untuk dikirimkan
    notify = PythonOperator(
        task_id="notify",
        python_callable=lambda ti: task_notify(ti.xcom_pull(task_ids="report"))
    )

    end = EmptyOperator(task_id="end")

    # Urutan Eksekusi DAG[cite: 1]
    start >> extract >> transform >> validate >> load >> report >> notify >> end