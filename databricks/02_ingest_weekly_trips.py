import os
import requests
from pyspark.sql import functions as F

# 1. Construct full NYC TLC CloudFront URLs safely
base_host = "https://" + "d37ci6vzurychx" + ".cloudfront.net"
trip_url = base_host + "/trip-data/yellow_tripdata_2024-01.parquet"
zone_url = base_host + "/misc/taxi_zone_lookup.csv"

# 2. Use your existing Catalog, Schema, and Volume
catalog_name = "nyc_taxi_lakehouse"
schema_name = "bronze"
volume_path = "/Volumes/nyc_taxi_lakehouse/bronze/landing_files"

local_trip_path = f"{volume_path}/yellow_2024_01.parquet"
local_zone_path = f"{volume_path}/taxi_zone_lookup.csv"  # Change filename if yours is named differently

# 3. Download files into your landing_files Volume (skips if already downloaded)
def download_file(url, dest_path):
    if not os.path.exists(dest_path):
        print(f"Downloading {url}...")
        headers = {"User-Agent": "Mozilla/5.0"}
        response = requests.get(url, headers=headers, stream=True)
        response.raise_for_status()
        with open(dest_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
    else:
        print(f"Using existing file in Volume: {dest_path}")

download_file(trip_url, local_trip_path)
download_file(zone_url, local_zone_path)

# 4. Load Zone Lookup into Bronze Delta Table
zones_table = f"{catalog_name}.{schema_name}.raw_taxi_zones"
df_zones = (
    spark.read.option("header", "true")
    .option("inferSchema", "true")
    .csv(local_zone_path)
)
df_zones.write.format("delta").mode("overwrite").saveAsTable(zones_table)

# 5. Load Trips in 7-Day Incremental Batches
trips_table = f"{catalog_name}.{schema_name}.raw_yellow_trips"
df_full_month = spark.read.parquet(local_trip_path)

if spark.catalog.tableExists(trips_table):
    last_date = spark.table(trips_table).agg(F.max("tpep_pickup_datetime")).collect()[0][0]
else:
    last_date = "2023-12-31 23:59:59"

df_weekly_batch = (
    df_full_month
    .filter(
        (F.col("tpep_pickup_datetime") > F.lit(last_date)) &
        (F.col("tpep_pickup_datetime") <= F.date_add(F.lit(last_date), 7))
    )
    .withColumn("_ingested_at", F.current_timestamp())
)

batch_count = df_weekly_batch.count()

if batch_count > 0:
    df_weekly_batch.write.format("delta").mode("append").saveAsTable(trips_table)
    print(f"Success! Appended {batch_count} rows for the week after {last_date}.")
else:
    print("No new rows found for this date window.")
