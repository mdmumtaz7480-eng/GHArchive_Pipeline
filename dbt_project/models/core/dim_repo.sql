-- Dimension: one row per repository. Names can change, so we keep the most recent name seen.
select
    repo_id,
    arg_max(repo_name, created_at)                       as repo_name,
    split_part(arg_max(repo_name, created_at), '/', 1)   as repo_owner,
    min(created_at)                                      as first_seen_at
from {{ ref('stg_events') }}
group by repo_id
