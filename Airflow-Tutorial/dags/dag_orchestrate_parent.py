#imports
from dag_orchestrate_1 import first_orchestrator_dag
from dag_orchestrate_2 import second_orchestrator_dag
from airflow.sdk import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

#Defines the dag
@dag
def dag_orchestrate_parent():
    
    #Creates a task for the first orchestrator dag
    trigger_first_dag = TriggerDagRunOperator(
        task_id="trigger_first_orchestrator_dag",
        trigger_dag_id="first_orchestrator_dag",
        wait_for_completion=True #optional, waits for completion
    )
    
    #Creates a task for the second orchestrator dag
    trigger_second_dag = TriggerDagRunOperator(
        task_id="trigger_second_orchestrator_dag",
        trigger_dag_id="second_orchestrator_dag",
        wait_for_completion=True #optional, waits for completion

    )

    #adds the steps to complete the dags in order
    trigger_first_dag >> trigger_second_dag

#registers the dag and 
dag_orchestrate_parent()