{{
    config(
        materialized='table'
    )
}}

select
    location_id as zone_id,
    borough,
    zone_name,
    service_zone,
    case
        when location_id in (1, 132, 138) then true
        else false
    end as is_airport_zone
from {{ ref('stg_taxi_zones') }}
