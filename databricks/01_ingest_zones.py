import requests
from pyspark.sql import functions as F

domain = "d37ci6vzurychx" + ".cloudfront.net"
zone_url = f"https://{domain}/misc/taxi_zone_lookup.csv"
volume_path = "/Volumes/nyc_taxi_lakehouse/bronze/landing_files/taxi_zone_lookup.csv"

print("Fetching:", zone_url)
headers = {"User-Agent": "Mozilla/5.0"}
response = requests.get(zone_url, headers=headers)
response.raise_for_status()

with open(volume_path, "wb") as f:
    f.write(response.content)

df_zones = (
    spark.read.option("header", "true")
    .option("inferSchema", "true")
    .csv(volume_path)
    .withColumn("_ingested_at", F.current_timestamp())
)

df_zones.write.format("delta").mode("overwrite").saveAsTable("nyc_taxi_lakehouse.bronze.raw_taxi_zones")
print("Zones loaded:", df_zones.count())
