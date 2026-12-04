select
    event_date,
    source,
    count(distinct event_id) as event_count
from {{ ref('stg_events') }}
group by event_date, source
