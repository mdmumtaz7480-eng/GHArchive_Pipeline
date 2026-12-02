# Presentation and Q&A prep

Format: about 15 minutes of presentation plus 5 minutes of questions. **Every member can be asked about any part of the project**, so everyone reads this whole sheet.

## 1. Timing plan (17 slides, about 15 minutes)

| # | Slide | Time | Suggested speaker (swap as you like) |
|---|---|---|---|
| 1 | Cover | 0:30 | A |
| 2 | The problem | 1:00 | A |
| 3 | The data (GH Archive) | 1:00 | A |
| 4 | Architecture | 1:30 | A |
| 5 | Tools and why | 1:30 | B |
| 6 | The DAG | 1:00 | B |
| 7 | Live demo | 3:00 | B |
| 8 | Data lake and Parquet | 1:00 | B |
| 9 | Warehouse model | 1:30 | C |
| 10 | dbt tests | 1:00 | C |
| 11 | Dashboard, tiles 1 and 2 | 1:00 | C |
| 12 | Dashboard, tiles 3 and 4 | 0:45 | C |
| 13 | Insights | 1:00 | C |
| 14 | The noon spike | 1:00 | C |
| 15 | Challenges | 1:30 | A |
| 16 | Limits and next steps | 0:45 | A |
| 17 | Takeaways and questions | 0:30 | A |

The sum is a little over 15 minutes if the demo runs long. If you are short on time, cut slide 14 to 30 seconds and skip slide 16 aloud (the audience can read it). Speaker notes with a talk track are attached to every slide.

## 2. Before the talk: demo checklist

1. Docker Desktop running, **memory at least 6 GB**. Close other heavy apps.
2. Stack already up (`make ps` shows everything running or healthy). Do **not** run `make up` live: the first build takes about 5 minutes.
3. Full 7-day data already loaded (`make check` shows 7 dates, about 29.8 M events in total).
4. Browser tabs open and logged in: Airflow (localhost:8080, DAG grid), MinIO console (localhost:9001), Metabase dashboard (localhost:3000).
5. Reset the Airflow Variable to all hours after any sample run: `airflow variables set gharchive_hours 0-23`.
6. Live command: `make sample` (hours 0-2 of one day, about a minute). Never run `make run` live (40 to 60 minutes).
7. **Fallback if the network or Docker fails:** show the Airflow run history (7 green runs), the MinIO folders, and the dashboard screenshots in `dashboard/screenshots/`.

## 3. Numbers to know by heart

| Fact | Value |
|---|---|
| Period / files | 2024-01-01 to 2024-01-07, 168 hourly files |
| Events loaded | 29,804,343 raw; 29,804,303 after staging (40 removed) |
| Raw size / warehouse size | about 12.5 GB gzipped JSON in MinIO (about 13 GB with Parquet); DuckDB file about 4.6 GB |
| One hour | 74.5 MB gzipped JSON to 3.0 MB Parquet (about 25 times smaller), about 154,000 events |
| Dimensions | 15 event types, 2.9 M repositories, 2.0 M accounts |
| Tests | 21 dbt tests, all pass |
| Run time | about 5 minutes per day; the 7-day backfill about 40 to 60 minutes |
| Event types | PushEvent 66.9%, CreateEvent 10.4%, PullRequestEvent 5.6%, WatchEvent 4.3%, IssueCommentEvent 3.8% |
| Weekly rhythm | mid-week 4.7 to 4.8 M events per day; Saturday 3.35 M (about 30% lower) |
| Bots | 2,039 accounts (0.10%) produce 19.5% of events; github-actions[bot] alone 13.4% |
| 12:00 UTC | 1.65 M events (vs 1.26 M at 11:00); 36.4% bots; 529,551 from github-actions[bot]; most distinct accounts at 14:00 UTC (305,845) |
| Mart sizes | 105 / 168 / 1,400 rows (daily, hourly, top repos) |

## 4. Likely questions, with answers

### Problem and data
**Why this dataset?** It is public and needs no key, large enough (about 30 M events a week) to need real engineering, and messy in realistic ways: varying payloads, duplicates, bots.

**Why only 7 days?** One day is about 1.8 GB compressed. Seven days is enough to show weekly patterns and exercise a real backfill on a laptop; the pipeline takes a date range, so more days only costs time and disk (about 13 GB per week).

**Is it batch or streaming, and why?** Batch. GH Archive publishes hourly files, and the questions (daily trends, hourly profile) do not need second-level latency. Streaming (Kafka) would add complexity without benefit.

**Is the data personal?** It has public GitHub usernames and repository names. The dashboard shows aggregate counts and public repository names only.

### Architecture and tools
**Why Airflow and not a cron job?** Cron cannot retry, track dependencies, show history or backfill. Airflow does all four, and backfill is how we loaded 7 days.

**Why MinIO?** S3-compatible object storage with no cloud cost. The code uses the S3 API, so moving to AWS S3 or GCS later is a configuration change.

**Why Parquet?** Columnar and compressed: 74.5 MB to 3.0 MB per hour, typed columns, and DuckDB reads it directly. CSV would be larger and untyped.

**Why DuckDB and not BigQuery or Postgres?** DuckDB is an embedded columnar engine: no server, no cloud account or cost, fast aggregation over tens of millions of rows within 8 GB of RAM. Postgres is row-oriented, so aggregations are much slower. BigQuery would add cost and cloud setup without benefit at this size.

**Why dbt?** It gives modular SQL with a dependency graph, tests and documentation, so transformations are reviewable and tested instead of ad hoc scripts.

**Why is Postgres in the architecture if DuckDB is the warehouse?** Metabase cannot read DuckDB natively (it needs a community driver that must match the Metabase version, and we did not want an unvetted download), and DuckDB allows only one writer, so an open dashboard could block pipeline runs. The three marts are tiny aggregates, so we copy them to Postgres after each run. DuckDB remains the warehouse; Postgres only serves BI.

**Why not Spark or Kafka?** About 30 M rows fit on one laptop and the pipeline is batch. Spark or Kafka would add infrastructure and failure modes without adding value. They are listed as possible upgrades only if the data grew by orders of magnitude.

**What happens if the cloud is needed later?** Swap MinIO for S3 or GCS (same API), DuckDB for BigQuery (dbt adapter change), keep Airflow and dbt. The structure of the pipeline does not change.

### Pipeline and orchestration
**What does idempotent mean here and how did you achieve it?** Re-running a step gives the same result without duplicates. Object keys come from date and hour (re-upload overwrites), the DuckDB load deletes rows of the same source file before inserting, and marts are rebuilt on each run.

**What happens when a task fails?** Each task retries twice with a one-minute delay. If it still fails, downstream tasks do not run, so a failed `dbt_test` prevents `export_marts` and the dashboard keeps its previous data.

**How does the backfill work?** `airflow dags backfill` creates one DAG run per day between two dates (`make run START=... END=...`). `max_active_runs=1` runs them one at a time because DuckDB has a single writer.

**Why does each task loop over hours instead of one task per hour?** We tried dynamically mapped tasks first. In Airflow 2.10, `dags backfill` deadlocked on them, so we simplified. Because every step is idempotent, a retry just redoes the hour. The trade-off is less granular retries and no per-hour parallelism.

**How would you schedule this in production?** Unpause the DAG; it is already scheduled `@daily` with `catchup=False`. Each run loads the day of its logical date. GH Archive publishes hourly, so a production run would use a delay after midnight.

### Warehouse and dbt
**Explain the schema.** `stg_events` deduplicates and types the events. Three dimensions (`dim_event_type`, `dim_repo`, `dim_actor`) and one fact (`fct_events`, one row per event) form a star schema. Three marts (`daily_event_counts`, `hourly_activity`, `top_repos`) pre-aggregate what each dashboard tile needs.

**Why a star schema and marts, not just one big table?** The fact and dimensions stay reusable for new questions (like the bot investigation), while the marts make dashboard queries instant. A single wide table would repeat repository and account text on every row.

**How did you handle partitioning?** The data lake is partitioned by date (`year=/month=/day=`). DuckDB tables cannot be partitioned, so `fct_events` is physically ordered by date and hour, which lets date filters skip data.

**What payload fields do you keep and why?** Only `action`, `ref`, `ref_type` and commit count. The payload varies by event type and is most of the file size. The trade-off is that questions needing other fields (pull-request details) require going back to the raw files, which are kept.

**What tests do you have?** 21: `not_null` and `unique` on keys, `relationships` from the fact to every dimension, `accepted_values` for hours and event types. The event-type test is a warning so a new GitHub type does not break the pipeline.

**How do you handle duplicates?** Staging keeps one row per `event_id`. Across the week 40 rows (0.0001%) were removed as duplicates or missing an actor or repository. The `unique` test on the fact table proves it.

**Why do you rebuild all tables each run?** Simplicity: marts are tiny and the full rebuild takes about a minute. The cost grows with data, so incremental models are our first extension.

### Dashboard and insights
**What does the dashboard show?** Four tiles: share of events by type, events per day, top 10 repositories, activity by hour (UTC), with one Date filter wired to all four and a one-sentence insight under each tile (the insights describe the full week). For 3 to 5 January the donut total (14,303,893) equals the sum of the three bars, which shows the filter is wired end to end.

**What is the most interesting finding?** The noon peak. Hour 12 UTC is the busiest (1.65 M events), but bots are 36.4% of that hour and `github-actions[bot]` alone made 529,551 events, consistent with scheduled workflows at noon. The number of distinct accounts peaks later, at 14:00 UTC. We found it with two SQL queries over the core tables.

**Is the bot claim certain?** No. The bot flag only uses the `[bot]` suffix, so we may undercount automation by ordinary accounts, and the explanation (scheduled workflows) is an interpretation consistent with the data, not stated by GH Archive.

**Why are the top repositories odd?** Several have 140,000 to 400,000 events a week and belong to one owner whose account made 1.5 M events (5% of all). They look like automated or high-frequency personal pushes rather than popular projects. A better ranking would need bot and spam filtering.

**Why is activity lower on Saturday?** Developers work less at weekends; Saturday 6 January had about 30% fewer events than mid-week days. With one week we cannot say how stable the pattern is.

**Why UTC?** GH Archive timestamps are UTC and carry no location, so we cannot convert to local time by region.

### Challenges and engineering judgement
**What went wrong?** (1) A pinned MinIO image tag did not exist: official images are no longer published, so we use a maintained build pinned by digest. (2) Backfill deadlocked on mapped tasks, so tasks loop over hours. (3) On day 3 a DuckDB aggregation ran out of memory and the container was killed: we aggregated on narrow keys first, dropped a `count(distinct)`, ran dbt on one thread and raised the container limit to 3 GB. (4) DuckDB's single writer and Metabase's lack of a driver led to the Postgres serving layer.

**What would you do differently?** Test at full data size earlier (a 3-hour test passed; only the full week exposed the memory problem), verify image tags before pinning, and test from a clean clone sooner.

**How do you know it is reproducible?** Versions are pinned, `make up` creates the config, and the README gives expected output for each step. **Be honest:** only claim "tested from a clean clone" if your team has actually done it (see section 5).

**What are the limitations?** Bot detection by name only; top-10 over a date range is approximate because we keep each day's top 200; three copies of the events make the DuckDB file about 4.6 GB; one week of data and UTC time only; default credentials are for local use only.

**What are the next steps?** Bot and spam filtering, dbt incremental models, cloud storage and warehouse, alerting on failed runs, richer payload fields.

**What did each of you contribute?** (Prepare this one yourselves: say who built or studied what, but remember everyone must still explain the whole pipeline.)

## 5. Do before you present

- [x] Team names and repo URL are filled in (cover slide, report, README).
- [ ] **Test on a clean clone:** clone the repository into a new folder and follow the README (`make up`, `make sample`, `make check`, `make dashboard`). Fix anything that differs from the README.
- [ ] Each member says the architecture and the tool justifications aloud once, without notes.
- [ ] Run the live demo once end to end, with a timer.
- [ ] Prepare an answer to "what did each member contribute?".

## 6. Rules for answering

- If you do not know, say what you would check and where (for example, "we can look in the dbt model or the Airflow log").
- Point to evidence: a number from the dashboard, a test result, a line in the README.
- Name trade-offs openly: every design decision here has a cost, and saying so is a strength.
- Do not claim more than the data shows (one week; bot flag by name; the noon explanation is an interpretation).
