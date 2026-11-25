-- Mart: the 200 most active repositories per day. Feeds "Top 10 most active repositories".
-- Memory-friendly: aggregate on the narrow key (event_date, repo_id) first, keep the daily
-- top 200, and only then join the repo name. (An earlier version grouped by repo_name and used
-- count(distinct actor_id); it ran out of memory on multi-day data.)
-- Keeping 200/day (not all repos) keeps the table small; a top-10 over a date range is an
-- approximation only if a repo is outside the daily top 200 on some days.
with daily as (
    select
        event_date,
        repo_id,
        count(*) as event_count
    from {{ ref('fct_events') }}
    group by 1, 2
    qualify row_number() over (partition by event_date order by count(*) desc) <= 200
)

select
    d.event_date,
    d.repo_id,
    r.repo_name,
    d.event_count
from daily d
join {{ ref('dim_repo') }} r using (repo_id)
