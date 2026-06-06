-- Daily trip analytics mart: one row per pickup_date.

select
    pickup_date,
    count(*) as num_trips,
    count(distinct pu_location_id) as active_pickup_zones,
    round(sum(total_amount), 2) as total_revenue,
    round(avg(fare_amount), 2) as avg_fare,
    round(avg(trip_distance), 3) as avg_distance_mi,
    round(avg(trip_minutes), 1) as avg_trip_minutes,
    sum(case when is_tipped then 1 else 0 end) as tipped_trips
from {{ ref('stg_trips') }}
group by pickup_date
order by pickup_date
