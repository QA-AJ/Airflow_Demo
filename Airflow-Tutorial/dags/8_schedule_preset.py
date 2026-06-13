#Imports
from airflow.sdk import dag, task
from pendulum import datetime

#Creating a dag via decorators
@dag(
        dag_id="first_schedule_dag",
        start_date= datetime(year=2026, month=1, day=1, tz="America/Halifax"), #flags for the start date
        schedule="@daily", #Scheduled for daily runs
        is_paused_upon_creation=False, #allows the Dag to run immediately
        catchup=True #adds catchup parameter
)
def first_schedule_dag():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        print("This is the third task. DAG complete!")

    #Definiting the dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    #First task into second into third
    first >> second >> third

#Registering the dag
first_schedule_dag()