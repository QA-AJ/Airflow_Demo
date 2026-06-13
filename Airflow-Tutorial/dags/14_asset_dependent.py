#Imports
from airflow.sdk import dag, task, asset
from pendulum import datetime
import os
from asset_13 import fetch_data

#Creating an asset
@asset(
    schedule=fetch_data,
    uri="/opt/airflow/logs/data/data_processed.txt", #where the asset is pointing to. Completely optional but good for clarity
    name="processed_data"
)

def process_data(self):
    
    #creating a directory
    os.makedirs(os.path.dirname(self.uri), exist_ok=True)

    #Fetching data via writing to a file
    with open(self.uri, 'w') as f:
        f.write(f"Data processed successfully")

    print(f"Dat processed to {self.uri}")