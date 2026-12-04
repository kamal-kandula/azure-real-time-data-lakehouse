select
    cast(event_id as string) as event_id,
    cast(event_time as timestamp) as event_time,
    cast(source as string) as source,
    cast(event_date as date) as event_date
from {{ source('lakehouse', 'silver_events') }}
