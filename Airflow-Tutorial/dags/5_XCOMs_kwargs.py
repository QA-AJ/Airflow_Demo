#Imports
from airflow.sdk import dag, task

#Creating a dag via decorators
@dag(
        dag_id="xcoms_dag_kwargs",
)
def xcoms_dag_kwargs():

    @task.python
    def first_task(**kwargs):

        #Extracting ti from kwargs to push Xcoms manually
        ti = kwargs['ti']

        print("Extracting data... This is the first task")
        fetched_data = {"data": [1, 2, 3, 4, 5]} #dictionary
        ti.xcom_push(key='return_result', value=fetched_data)

    @task.python
    def second_task(**kwargs):
        
        ti = kwargs['ti']

        #Pulling Xcoms pushed by the first task
        fetched_data = ti.xcom_pull(task_ids='first_task', key='return_result')['data']

        transformed_data = fetched_data*2 #dictionary * 2
        transformed_data_dict = {"transf_data":transformed_data} #dictionary
        ti.xcom_push(key='return_result', value=transformed_data_dict)

    @task.python
    def third_task(**kwargs):
        ti = kwargs['ti']
        load_data = ti.xcom_pull(task_ids='second_task', key='return_result')
        return load_data

    #Definiting the dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    #First task into second into third
    first >> second >> third


#Registering the dag
xcoms_dag_kwargs()