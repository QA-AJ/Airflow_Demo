#Imports
from airflow.sdk import dag, task

#Creating a dag via decorators
@dag(
        dag_id="branch_dag",
)
def branch_dag():

    #extract task with manually inputted data for tasks below
    @task.python
    def extract_task(**kwargs):
        print("Extracting Data.....")
        ti = kwargs['ti']
        extracted_data_dict = {"api_extracted_data": [1,2,3],
                               "db_extracted_data":[4,5,6],
                               "s3_extracted_data":[7,8,9],
                               "weekend_flag":"false"}
        ti.xcom_push(key='return_value', value=extracted_data_dict) #pushes the data manually with a particular key and the value being the dictionary above

    #transform task with manually pushing the data
    @task.python
    def transform_task_api(**kwargs):
        ti = kwargs['ti']
        api_extracted_data = ti.xcom_pull(task_ids='extract_task')['api_extracted_data'] #pulls the data manually with a task_ids and then using the dictionary for the particular task
        print(f"Transforming API data: {api_extracted_data}.....") #dynamically prints the data
        transformed_api_data = [i*10 for i in api_extracted_data] #dictionary
        ti.xcom_push(key='return_value', value=transformed_api_data) #pushes the data manually with a particular key and the value being the dictionary above

    @task.python
    def transform_task_db(**kwargs):
        ti = kwargs['ti']
        db_extracted_data = ti.xcom_pull(task_ids='extract_task')['db_extracted_data'] #pulls the data manually with a task_ids and then using the dictionary for the particular task
        print(f"Transforming DB data: {db_extracted_data}.....") #dynamically prints the data
        transformed_db_data = [i*100 for i in db_extracted_data] #dictionary
        ti.xcom_push(key='return_value', value=transformed_db_data) #pushes the data manually with a particular key and the value being the dictionary above

    @task.python
    def transform_task_s3(**kwargs):
        ti = kwargs['ti']
        s3_extracted_data = ti.xcom_pull(task_ids='extract_task')['s3_extracted_data'] #pulls the data manually with a task_ids and then using the dictionary for the particular task
        print(f"Transforming S3 data: {s3_extracted_data}.....") #dynamically prints the data
        transformed_s3_data = [i*1000 for i in s3_extracted_data] #dictionary
        ti.xcom_push(key='return_value', value=transformed_s3_data) #pushes the data manually with a particular key and the value being the dictionary above
  
    #Creating the decider node
    @task.branch
    def decider_task(**kwargs):
        ti = kwargs['ti']
        weekend_flag = ti.xcom_pull(task_ids='extract_task')['weekend_flag']
        if weekend_flag =='true':
            return 'no_load_task'
        else:
            return 'load_task'
    
    #Echo the final task
    @task.bash
    def load_task(**kwargs):
        print("Loading data to destination.....")
        api_data = kwargs['ti'].xcom_pull(task_ids='transform_task_api') #pulls the data manually with a task_ids
        db_data = kwargs['ti'].xcom_pull(task_ids='transform_task_db') #pulls the data manually with a task_ids
        s3_data = kwargs['ti'].xcom_pull(task_ids='transform_task_s3') #pulls the data manually with a task_ids
        return f"echo 'Loaded Data: {api_data}, {db_data}, {s3_data}'" #dynamically prints the data
    
    #Function to run the final task if the weekend_flag is false
    @task.bash
    def no_load_task(**kwargs):
        print("No loading on weekends.....")
        return "echo 'No Load Task Executed'"


    #Definiting the dependencies
    extract = extract_task()
    transform_api = transform_task_api()
    transform_db = transform_task_db()
    transform_s3 = transform_task_s3()
    load = load_task()
    no_load = no_load_task()

    #Identifies which tasks run first to last. Parallel tasks require brackets. Incorporates decider to determine the task to be ran from the list at the end. This is not similar to parallel tasks
    extract >> [transform_api, transform_db, transform_s3] >> decider_task() >> [load, no_load]

#Registering the dag
branch_dag()