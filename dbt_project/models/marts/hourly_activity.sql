-- Mart: events and distinct active accounts per date and hour. Feeds "Activity by hour of day" (UTC).
select
    event_date,
    event_hour,
    count(*)                  as event_count,
    count(distinct actor_id)  as active_actors
from {{ ref('fct_events') }}
group by 1, 2
