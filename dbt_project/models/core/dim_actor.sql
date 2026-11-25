-- Dimension: one row per GitHub account (user or bot). Keeps the most recent login seen.
select
    actor_id,
    arg_max(actor_login, created_at)                     as actor_login,
    coalesce(arg_max(actor_login, created_at) like '%[bot]', false) as is_bot,
    min(created_at)                                      as first_seen_at
from {{ ref('stg_events') }}
group by actor_id
