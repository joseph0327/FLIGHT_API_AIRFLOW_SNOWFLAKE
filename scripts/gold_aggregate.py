import pandas as pd
from pathlib import Path

def run_gold_aggregate(**context):
    # Pulling the silver file path from XCom
    silver_file = context["ti"].xcom_pull(
        key="silver_file", task_ids="silver_transform"
    )

    #    
    df = pd.read_csv(silver_file)

    # Aggregating the data by origin_country
    agg = (
        df.groupby("origin_country")
        .agg(
            
            #
            total_flights=("icao24", "count"),

            # Calculating average velocity
            avg_velocity=("velocity", "mean"),
            
            # Calculating total on-ground flights
            on_ground=("on_ground", "sum")
        )
        .reset_index()
    )
    # Creating the gold directory if it doesn't exist and replacing "silver" with "gold" in the file path for the output
    gold_path = Path(silver_file.replace("silver","gold"))

    context["ti"].xcom_push(key="gold_file", value=str(gold_path))
    agg.to_csv(gold_path, index=False)