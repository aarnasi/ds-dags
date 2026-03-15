from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime


def process_data(data_chunk):
    return f"Processed {data_chunk}"


def synthesize_results(**kwargs):
    # Pulls results from all 'process_task' instances
    ti = kwargs['ti']
    results = [ti.xcom_pull(task_ids=f'process_{i}') for i in range(3)]
    print(f"Synthesized: {results}")


with DAG('orchestrator_worker_synthesizer', start_date=datetime(2026, 3, 14)) as dag:
    # 1. Orchestrate parallel workers
    workers = [
        PythonOperator(task_id=f'process_{i}', python_callable=process_data, op_args=[i])
        for i in range(3)
    ]

    # 2. Synthesize results
    synthesizer = PythonOperator(
        task_id='synthesizer',
        python_callable=synthesize_results
    )

    workers >> synthesizer