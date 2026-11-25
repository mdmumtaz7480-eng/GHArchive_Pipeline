-- Dimension: event types with a human-friendly category used for dashboard grouping.
select distinct
    event_type,
    case event_type
        when 'PushEvent'                      then 'Code'
        when 'CreateEvent'                    then 'Code'
        when 'DeleteEvent'                    then 'Code'
        when 'PullRequestEvent'               then 'Collaboration'
        when 'PullRequestReviewEvent'         then 'Collaboration'
        when 'PullRequestReviewCommentEvent'  then 'Collaboration'
        when 'IssuesEvent'                    then 'Collaboration'
        when 'IssueCommentEvent'              then 'Collaboration'
        when 'CommitCommentEvent'             then 'Collaboration'
        when 'WatchEvent'                     then 'Popularity'
        when 'ForkEvent'                      then 'Popularity'
        else 'Other'
    end as event_category
from {{ ref('stg_events') }}
