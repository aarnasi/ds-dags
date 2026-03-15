from airflow.decorators import dag, task
from datetime import datetime


@dag(dag_id='taskflow',start_date=datetime(2026, 1, 1), catchup=False)
def data_pipeline():
    @task
    def extract():
        return [1, 2, 3, 4, 5]

    @task
    def process(data):
        return [i * 2 for i in data]

    @task
    def process2():
        return [i * 2 for i in range(5)]

    process2()
    t1 = extract()
    t2 = process(t1)

data_pipeline()