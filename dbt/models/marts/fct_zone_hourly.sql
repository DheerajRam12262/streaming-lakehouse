-- Zone x hour demand mart: feeds dashboards and the rolling features below.

select
    pu_location_id,
    pickup_hour,
    count(*) as num_trips,
    round(sum(total_amount), 2) as revenue,
    round(avg(trip_distance), 3) as avg_distance_mi
from {{ ref('stg_trips') }}
group by pu_location_id, pickup_hour
order by pu_location_id, pickup_hour
