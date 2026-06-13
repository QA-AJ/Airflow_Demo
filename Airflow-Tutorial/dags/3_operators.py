#Imports
from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator
#from airflow.providers.standard.operators.bash import BashOperator

#Creating a dag via decorators
@dag(
        dag_id="operators_dag",
)
def operators_dag():

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.bash
    def bash_task_modern():
        return "echo https://airflow.apache.org/"
    
    bash_task_oldschool = BashOperator(
    task_id="bash_task_oldschool",
    bash_command="echo https://airflow.apache.org/"
    )

    #Definiting the dependencies
    first = first_task()
    second = second_task()
    bash_modern = bash_task_modern()
    bash_oldschool = bash_task_oldschool

    #First task into second into third
    first >> second >> bash_modern >> bash_oldschool

#Registering the dag
operators_dag()