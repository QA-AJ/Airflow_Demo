#Imports
from airflow.sdk import dag, task

#Creating a dag via decorators
@dag(
        dag_id="versioned_dag",
)
def versioned_dag():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        print("This is the third task. DAG complete!")

    @task.python
    def version_task():
        print("This is the version task. DAG version 2.0!")

    #Definiting the dependencies
    first = first_task()
    second = second_task()
    third = third_task()
    version = version_task()

    #First task into second into third
    first >> second >> third >> version

#Registering the dag
versioned_dag()