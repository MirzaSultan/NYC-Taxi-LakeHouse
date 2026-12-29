{{
    config(
        materialized='table'
    )
}}

with date_bounds as (
    select
        coalesce(min(to_date(pickup_datetime)), to_date('2024-01-01')) as min_date,
        coalesce(max(to_date(pickup_datetime)), to_date('2024-01-31')) as max_date
    from {{ ref('stg_yellow_trips') }}
),

date_spine as (
    select
        explode(sequence(min_date, max_date, interval 1 day)) as date_day
    from date_bounds
)

select
    cast(date_format(date_day, 'yyyyMMdd') as int) as date_key,
    date_day as full_date,
    year(date_day) as year,
    month(date_day) as month_number,
    date_format(date_day, 'MMMM') as month_name,
    day(date_day) as day_of_month,
    dayofweek(date_day) as day_of_week_num,
    date_format(date_day, 'EEEE') as day_name,
    case
        when dayofweek(date_day) in (1, 7) then true
        else false
    end as is_weekend
from date_spine
