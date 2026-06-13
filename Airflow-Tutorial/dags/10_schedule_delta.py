#Imports
from airflow.sdk import dag, task
from pendulum import datetime, duration
from airflow.timetables.trigger import DeltaTriggerTimetable

#Creating a dag via decorators
@dag(
        dag_id="delta_schedule_dag",
        start_date= datetime(year=2026, month=1, day=26, tz="America/Halifax"), #flags for the start date
        schedule=DeltaTriggerTimetable(duration(days=3)), #Scheduled for daily runs
        end_date= datetime(year=2026, month=1, day=31, tz="America/Halifax"), #flags for the end date
        is_paused_upon_creation=False, #allows the Dag to run immediately
        catchup=True #adds catchup parameter
)
def delta_schedule_dag():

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
delta_schedule_dag()