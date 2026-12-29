{{
    config(
        materialized='incremental',
        unique_key='trip_id',
        incremental_strategy='merge'
    )
}}

with trips as (
    select * from {{ ref('stg_yellow_trips') }}
    {% if is_incremental() %}
        where _ingested_at > (select max(_ingested_at) from {{ this }})
    {% endif %}
)

select
    t.trip_id,
    cast(date_format(t.pickup_datetime, 'yyyyMMdd') as int) as pickup_date_key,
    t.pickup_location_id as pickup_zone_id,
    t.dropoff_location_id as dropoff_zone_id,
    t.vendor_id,
    t.payment_type_id,
    case t.payment_type_id
        when 1 then 'Credit Card'
        when 2 then 'Cash'
        when 3 then 'No Charge'
        when 4 then 'Dispute'
        else 'Unknown'
    end as payment_type_desc,
    t.pickup_datetime,
    t.dropoff_datetime,
    hour(t.pickup_datetime) as pickup_hour,
    round((unix_timestamp(t.dropoff_datetime) - unix_timestamp(t.pickup_datetime)) / 60.0, 2) as trip_duration_minutes,
    t.passenger_count,
    t.trip_distance_miles,
    t.fare_amount,
    t.tip_amount,
    case
        when t.fare_amount > 0 then round((t.tip_amount / t.fare_amount) * 100, 2)
        else 0
    end as tip_percentage,
    t.tolls_amount,
    t.congestion_surcharge,
    t.airport_fee,
    t.total_amount,
    t._ingested_at
from trips t
