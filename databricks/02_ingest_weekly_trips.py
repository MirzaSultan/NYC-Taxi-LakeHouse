import urllib.request
from datetime import datetime, timedelta
from pyspark.sql import functions as F

table_name = "nyc_taxi_lakehouse.bronze.raw_yellow_trips"

# 1. Check the latest pickup date already saved in Bronze
if spark.catalog.tableExists(table_name):
    last_date = spark.table(table_name).agg(F.max("tpep_pickup_datetime")).collect()[0][0]
else:
    last_date = datetime(2024, 1, 1, 0, 0, 0)

# 2. Define the 7-day window (and clamp to the start of next month so no days are skipped)
next_end_date = last_date + timedelta(days=7)
if next_end_date.month != last_date.month:
    next_end_date = datetime(next_end_date.year, next_end_date.month, 1, 0, 0, 0)

# 3. Dynamically pick the right monthly Parquet file from NYC TLC
year_month = last_date.strftime("%Y-%m")
trip_url = f"https://cloudfront.net_{year_month}.parquet"
local_path = f"/tmp/yellow_{year_month}.parquet"

print(f"Downloading {trip_url}...")
urllib.request.urlretrieve(trip_url, local_path)

# 4. Read, filter strictly for the next window, and add metadata
df_batch = (
    spark.read.parquet(f"file:{local_path}")
    .filter(
        (F.col("tpep_pickup_datetime") >= F.lit(last_date)) &
        (F.col("tpep_pickup_datetime") < F.lit(next_end_date))
    )
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_batch_window", F.lit(f"{last_date.date()} to {next_end_date.date()}"))
)

# 5. Append the mini-batch to the Bronze Delta table
row_count = df_batch.count()
if row_count > 0:
    df_batch.write.format("delta").mode("append").saveAsTable(table_name)
    print(f"Success! Appended {row_count} rows for {last_date} -> {next_end_date}")
else:
    print("No new rows found for this window.")
