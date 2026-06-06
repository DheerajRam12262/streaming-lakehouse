-- FEATURE MART: one ML-ready feature row per pickup zone.
-- Keyed by zone_id so a model can join features at serving time. tip_rate is bounded [0,1]
-- (enforced by tests/assert_tip_rate_bounds.sql).

select
    pu_location_id as zone_id,
    count(*) as trips,
    round(avg(fare_amount), 2) as avg_fare,
    round(avg(total_amount), 2) as avg_total,
    round(avg(trip_distance), 3) as avg_distance_mi,
    round(avg(passenger_count), 2) as avg_passengers,
    round(avg(trip_minutes), 1) as avg_trip_minutes,
    round(sum(case when is_tipped then 1 else 0 end) * 1.0 / count(*), 4) as tip_rate
from {{ ref('stg_trips') }}
group by pu_location_id
