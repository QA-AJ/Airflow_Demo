#Imports
from airflow.sdk import dag, task
import os

dir1 = "/opt/airflow/logs/data"
dir2 = "/opt/airflow/logs/data/output_3.txt"

#Creating a dag via decorators
@dag(
        dag_id="second_orchestrator_dag",
)
def second_orchestrator_dag():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        #creating a directory
        os.makedirs(os.path.dirname(dir1), exist_ok=True)

        #Fetching data via writing to a file
        with open(dir2, 'w') as f:
            f.write(f"Data processed successfully")

    #Definiting the dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    #First task into second into third
    first >> second >> third

#Registering the dag
second_orchestrator_dag()