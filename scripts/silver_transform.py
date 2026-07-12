import json
import pandas as pd
from pathlib import Path

# Function to transform bronze data to silver layer
def run_silver_transform(**context):
    execution_date = context["data_interval_start"].strftime("%Y%m%d%H%M%S")

    bronze_file = context["ti"].xcom_pull(
        key="bronze_file",
        task_ids="bronze_ingest"
    )

    if not bronze_file:
        raise ValueError("Bronze file path not found in XCom")

    # Creating the silver directory if it doesn't exist
    silver_path = Path("/opt/airflow/data/silver")
    silver_path.mkdir(parents=True, exist_ok=True)

    # Reading the bronze JSON file
    with open(bronze_file) as f:
        raw = json.load(f)
    
    # Creating a DataFrame from the raw data
    df_raw = pd.DataFrame(raw["states"])

    #assigning column names to the DataFrame based on the OpenSky API documentation
    df_raw.columns = [
        "icao24", "callsign", "origin_country", "time_position", "last_contact", "longitude",
        "latitude", "baro_altitude", "on_ground", 
        "velocity", "true_track", "vertical_rate",
        "sensors", "geo_altitude", "squawk",
        "spi", "position_source"
    ]

    #selecting only the required columns for silver layer
    df = df_raw[
        [
            "icao24",
            "origin_country",
            "velocity",
            "on_ground"
        ]
    ]

    #saving the silver DataFrame to a CSV file
    output_file = silver_path / f"flights_silver_{execution_date}.csv"
    df.to_csv(output_file, index=False)

    #pushing the silver file path to XCom for downstream tasks
    context["ti"].xcom_push(
        key="silver_file",
        value=str(output_file)
    )