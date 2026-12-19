CREATE CATALOG IF NOT EXISTS nyc_taxi_lakehouse;

CREATE SCHEMA IF NOT EXISTS nyc_taxi_lakehouse.bronze;
CREATE SCHEMA IF NOT EXISTS nyc_taxi_lakehouse.silver;
CREATE SCHEMA IF NOT EXISTS nyc_taxi_lakehouse.gold;


-- Managed volume for landing raw downloaded CSV/Parquet files
CREATE VOLUME IF NOT EXISTS nyc_taxi_lakehouse.bronze.landing_files;

