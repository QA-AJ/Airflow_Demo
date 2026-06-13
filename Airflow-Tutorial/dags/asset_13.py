#Imports
from airflow.sdk import dag, task, asset
from pendulum import datetime
import os

#Creating an asset
@asset(
    schedule="@daily",
    uri="/opt/airflow/logs/data/dsata_extract.txt", #where the asset is pointing to. Completely optional but good for clarity
    name="fetch_data"
)

def fetch_data(self):
    
    #creating a directory
    os.makedirs(os.path.dirname(self.uri), exist_ok=True)

    #Fetching data via writing to a file
    with open(self.uri, 'w') as f:
        f.write(f"Data fetched successfully")

    print(f"Dat written to {self.uri}")