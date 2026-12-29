{{
    config(
        materialized='table'
    )
}}

select
    cast(LocationID as int) as location_id,
    trim(Borough) as borough,
    trim(Zone) as zone_name,
    trim(service_zone) as service_zone
from {{ source('bronze', 'raw_taxi_zones') }}
where LocationID is not null
