-- Mart: events per day per type. Feeds "Share of events by type" and "Events per day".
select
    f.event_date,
    f.event_type,
    d.event_category,
    count(*) as event_count
from {{ ref('fct_events') }} f
join {{ ref('dim_event_type') }} d using (event_type)
group by 1, 2, 3
