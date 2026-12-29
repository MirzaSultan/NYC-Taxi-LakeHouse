{{
    config(
        materialized='incremental',
        unique_key='trip_id',
        incremental_strategy='merge'
    )
}}

with source as (
    select * from {{ source('bronze', 'raw_yellow_trips') }}
    {% if is_incremental() %}
        where _ingested_at > (select max(_ingested_at) from {{ this }})
    {% endif %}
),

cleaned as (
    select
        md5(
            concat_ws(
                '|',
                coalesce(cast(VendorID as string), ''),
                coalesce(cast(tpep_pickup_datetime as string), ''),
                coalesce(cast(tpep_dropoff_datetime as string), ''),
                coalesce(cast(PULocationID as string), ''),
                coalesce(cast(DOLocationID as string), ''),
                coalesce(cast(fare_amount as string), ''),
                coalesce(cast(trip_distance as string), '')
            )
        ) as trip_id,
        cast(VendorID as int) as vendor_id,
        cast(tpep_pickup_datetime as timestamp) as pickup_datetime,
        cast(tpep_dropoff_datetime as timestamp) as dropoff_datetime,
        cast(passenger_count as int) as passenger_count,
        cast(trip_distance as double) as trip_distance_miles,
        cast(RatecodeID as int) as rate_code_id,
        store_and_fwd_flag,
        cast(PULocationID as int) as pickup_location_id,
        cast(DOLocationID as int) as dropoff_location_id,
        cast(payment_type as int) as payment_type_id,
        cast(fare_amount as double) as fare_amount,
        cast(extra as double) as extra_amount,
        cast(mta_tax as double) as mta_tax,
        cast(tip_amount as double) as tip_amount,
        cast(tolls_amount as double) as tolls_amount,
        cast(improvement_surcharge as double) as improvement_surcharge,
        cast(total_amount as double) as total_amount,
        cast(congestion_surcharge as double) as congestion_surcharge,
        cast(Airport_fee as double) as airport_fee,
        _ingested_at
    from source
    where fare_amount > 0
      and trip_distance > 0
      and tpep_pickup_datetime is not null
      and tpep_dropoff_datetime is not null
      and tpep_dropoff_datetime >= tpep_pickup_datetime
      and tpep_pickup_datetime >= '2024-01-01'
      and tpep_pickup_datetime < '2024-02-01'
),

deduplicated as (
    select
        *,
        row_number() over (partition by trip_id order by _ingested_at desc) as row_num
    from cleaned
)

select * except (row_num)
from deduplicated
where row_num = 1
