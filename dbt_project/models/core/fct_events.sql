-- Fact: one row per event, foreign keys to the dimensions.
-- Physically sorted by date/hour so date-range filters scan few row groups (DuckDB zone maps).
select
    event_id,
    event_type,
    actor_id,
    repo_id,
    payload_action,
    payload_commit_count,
    created_at,
    event_date,
    event_hour
from {{ ref('stg_events') }}
order by event_date, event_hour
