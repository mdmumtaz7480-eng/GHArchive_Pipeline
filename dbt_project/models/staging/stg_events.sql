-- Staging: one clean, deduplicated, typed row per GitHub event.
-- GH Archive occasionally repeats an event across hourly files, so we keep one row per event_id.
select
    event_id,
    event_type,
    actor_id,
    actor_login,
    repo_id,
    repo_name,
    payload_action,
    payload_ref_type,
    payload_commit_count,
    is_public,
    created_at,
    event_date,
    event_hour
from {{ source('raw', 'events') }}
where actor_id is not null
  and repo_id is not null
qualify row_number() over (partition by event_id order by created_at) = 1
