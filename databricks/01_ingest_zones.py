import urllib.request
from pyspark.sql import functions as F

zone_url = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
urllib.request.urlretrieve(zone_url, "/tmp/taxi_zones.csv")

df_zones = (
    spark.read.option("header", "true")
    .option("inferSchema", "true")
    .csv("file:/tmp/taxi_zones.csv")
    .withColumn("_ingested_at", F.current_timestamp())
)

df_zones.write.format("delta").mode("overwrite").saveAsTable("nyc_taxi_lakehouse.bronze.raw_taxi_zones")
print("Zones loaded:", df_zones.count())
