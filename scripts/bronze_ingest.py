import requests
import json
from datetime import datetime
from pathlib import Path

URL = "https://opensky-network.org/api/states/all"

def run_bronze_ingestion(**context):
    # Fetching data from the OpenSky API
    response = requests.get(URL, timeout=30)
    response.raise_for_status()

    # Saving the fetched data to a JSON file in the bronze layer
    data = response.json()

    # Creating a timestamped filename for the bronze data
    timestamp = datetime.utcnow().strftime("%Y%m%d%H%M%S")

    # Creating the bronze directory if it doesn't exist
    path = Path(f"/opt/airflow/data/bronze/flights_{timestamp}.json")
    with open(path, "w") as f:
        json.dump(data, f)
    
    # Pushing the path of the bronze file to XCom for downstream tasks
    context["ti"].xcom_push(key="bronze_file", value=str(path))

    