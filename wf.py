from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# 1. Define default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# 2. Define the Python functions (Tasks)
def start_task():
    print("Workflow started!")

def mid_task():
    print("Mid task is running!")

def end_task():
    print("Workflow finished!")

# 3. Instantiate the DAG
with DAG(
    'simple_bash_python_dag',
    default_args=default_args,
    description='A basic starter DAG',
    catchup=False,
) as dag:

    # 4. Define Operators
    task_1 = PythonOperator(
        task_id='print_start',
        python_callable=start_task,
    )

    task_2 = PythonOperator(
        task_id='print_mid',
        python_callable=mid_task,
    )

    task_3 = PythonOperator(
        task_id='print_end',
        python_callable=end_task,
    )

    # 5. Set Dependencies (The Pipeline)
    task_1 >> task_2 >> task_3