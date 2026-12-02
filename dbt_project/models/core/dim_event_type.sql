-- Dimension: event types with a readable label and a category used for dashboard grouping.
select distinct
    event_type,
    case event_type
        when 'PushEvent'                      then 'Code push'
        when 'CreateEvent'                    then 'Branch, tag or repository created'
        when 'DeleteEvent'                    then 'Branch or tag deleted'
        when 'PullRequestEvent'               then 'Pull request'
        when 'PullRequestReviewEvent'         then 'Pull request review'
        when 'PullRequestReviewCommentEvent'  then 'Pull request review comment'
        when 'IssuesEvent'                    then 'Issue'
        when 'IssueCommentEvent'              then 'Issue comment'
        when 'CommitCommentEvent'             then 'Commit comment'
        when 'WatchEvent'                     then 'Star'
        when 'ForkEvent'                      then 'Fork'
        when 'ReleaseEvent'                   then 'Release'
        when 'MemberEvent'                    then 'Collaborator change'
        when 'PublicEvent'                    then 'Repository made public'
        when 'GollumEvent'                    then 'Wiki page edit'
        when 'SponsorshipEvent'               then 'Sponsorship'
        else event_type
    end as event_label,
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
