-- Data-quality gate on the feature mart: tip_rate is a probability and must stay in [0, 1].
-- A dbt test passes when it returns zero rows; any row here is a contract violation in gold.

select
    zone_id,
    tip_rate
from {{ ref('feature_zone_profile') }}
where tip_rate < 0 or tip_rate > 1
