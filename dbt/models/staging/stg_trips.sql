-- Staging: the typed, deduped trip grain that the marts build on.
--
-- Full stack: this reads the SILVER Delta table. For the deterministic CI/local build it reads
-- the committed parquet fixture via DuckDB read_parquet, so `dbt build` is green with no JVM.

with source as (
    select * from read_parquet('{{ var("trips_source") }}')
),

typed as (
    select
        event_id,
        cast(event_ts as timestamp) as event_ts,
        vendor_id,
        cast(pickup_datetime as timestamp) as pickup_datetime,
        cast(dropoff_datetime as timestamp) as dropoff_datetime,
        passenger_count,
        trip_distance,
        pu_location_id,
        do_location_id,
        payment_type,
        fare_amount,
        tip_amount,
        tolls_amount,
        total_amount
    from source
)

select
    *,
    cast(pickup_datetime as date) as pickup_date,
    date_trunc('hour', pickup_datetime) as pickup_hour,
    date_diff('minute', pickup_datetime, dropoff_datetime) as trip_minutes,
    (tip_amount > 0) as is_tipped
from typed
