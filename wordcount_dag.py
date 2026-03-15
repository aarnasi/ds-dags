from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator


def synthesize_results(**kwargs):
    results=[]
    # Pulls results from all 'process_task' instances
    ti = kwargs['ti']
    results.append(ti.xcom_pull(task_ids='d2_scan'))
    results.append(ti.xcom_pull(task_ids='d3_scan'))
    print(f"Synthesized: {results}")

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="datascan_dag",
    default_args=default_args,
    params={"usecase_id": "1234", "data_path": "/path/to/data"},
    description="A simple DAG to run Spark wordcount via Docker",
    catchup=False,
) as dag:

    d1 = DockerOperator(
        task_id="d1_scan",
        image="us-central1-docker.pkg.dev/ml-apps-sinni12/cts-datascan/d1:v1",
        network_mode="bridge",
        api_version="auto",
        auto_remove="force",
        docker_url="unix://var/run/docker.sock",
        retry_delay=timedelta(minutes=5),
        command="--usecase_id {{ params.usecase_id }}",
        #command="--usecase_id {{dag_run.conf['usecase_id']}}",
        retries=3,
    )
    d2 = DockerOperator(
        task_id="d2_scan",
        image="d2:latest",
        network_mode="bridge",
        api_version="auto",
        auto_remove="force",
        command="--dataset_path {{ params.data_path }}",
        docker_url="unix://var/run/docker.sock",
    )
    d3 = DockerOperator(
        task_id="d3_scan",
        image="d3:latest",
        network_mode="bridge",
        api_version="auto",
        auto_remove="force",
        command="--dataset_path {{ params.data_path }}",
        docker_url="unix://var/run/docker.sock"
    )
    d4 = PythonOperator(
        task_id='synthesizer',
        python_callable=synthesize_results
    )

    data_loader = PythonOperator(
        task_id='data_path_loader',
        python_callable=lambda : print(f"Data path is: {{ params.data_path }}"),  # Just a placeholder function
    )

    d1 >> data_loader >> [d2, d3]
    [d2, d3] >> d4