# What is the open-source world doing? — a GH Archive batch pipeline

An end-to-end, reproducible data pipeline over [GH Archive](https://www.gharchive.org), the hourly
record of every public GitHub event. It ingests the raw files into a data lake, converts them to
Parquet, loads them into an analytical warehouse, builds analytics-ready tables with tested
transformations, and serves a dashboard. Everything runs locally with one command per step.

![Dashboard](dashboard/screenshots/dashboard_full_range.jpg)

## 1. Problem statement

GitHub events (pushes, pull requests, stars, forks, issues) show how developers work. We want to
answer:

- How does overall activity change over time (day by day, weekday vs weekend)?
- Which event types and which repositories dominate?
- At what hours of the day is the community most active?

The pipeline is **batch**, **scheduled daily** and **backfillable**: one run loads one day (24 hourly
files). We loaded 7 days (2024-01-01 to 2024-01-07), about 29.8 million events.

## 2. Architecture

```mermaid
flowchart LR
    A[GH Archive<br/>hourly .json.gz] -->|download| B
    subgraph dag["Airflow DAG gharchive_pipeline"]
        B[ingest] --> C[to_parquet] --> D[load_duckdb] --> E[dbt_run] --> F[dbt_test] --> G[export_marts]
    end
    B -->|raw/year=/month=/day=| M[(MinIO<br/>data lake)]
    C -->|processed/ Parquet| M
    M --> D
    D --> W[(DuckDB<br/>warehouse)]
    E --> W
    G -->|3 small marts| P[(Postgres<br/>serving layer)]
    P --> MB[Metabase<br/>dashboard]
```

| Layer | Tool | Where |
|---|---|---|
| Orchestration | Apache Airflow 2.10.5 (`LocalExecutor`) | `airflow/dags/gharchive_pipeline.py` |
| Data lake (raw + processed) | MinIO (S3-compatible) | bucket `gharchive` |
| Processing (JSON → Parquet) | Python + DuckDB | `processing/to_parquet.py` |
| Warehouse | DuckDB (single file) | `warehouse/gharchive.duckdb` |
| Transformations | dbt-core 1.8.9 + dbt-duckdb 1.8.4 | `dbt_project/` |
| Serving layer | PostgreSQL 16 (database `analytics`) | `processing/export_marts.py` |
| Dashboard | Metabase v0.50.36 | `dashboard/` |
| Packaging | Docker Compose + Makefile | `docker-compose.yml`, `Makefile` |

### Why each tool (and not another)

- **Docker Compose** gives reproducibility: the same stack starts the same way on every machine.
- **Airflow** provides scheduling, retries, task dependencies and **backfills**, which this use case
  needs (history is loaded by backfilling daily runs).
- **MinIO** is an S3-compatible data lake with no cloud cost. The raw zone keeps the original files
  untouched, so any transformation can be re-run from the source of truth.
- **Parquet** is columnar and compressed: an hourly file shrinks from ~75 MB of gzipped JSON to ~3 MB,
  and DuckDB reads it directly.
- **DuckDB** is an embedded columnar analytical database: no server, fast aggregations, runs in 8 GB
  of RAM. We chose it over BigQuery to avoid cost and cloud setup while keeping columnar analytics.
- **dbt** makes transformations modular, version-controlled, tested and documented.
- **Postgres as a serving layer** (not part of the warehouse): Metabase cannot read DuckDB natively
  (it needs an unvetted community driver) and DuckDB allows only one writer, so an open dashboard
  could block pipeline runs. The marts are tiny aggregates, so they are copied to Postgres after
  every run and Metabase reads those.
- **Metabase** builds dashboards with filters quickly and runs in Docker.

We deliberately did **not** use Kafka, Spark or a cloud warehouse: the data (~30 M rows) fits on one
machine, and each extra tool would add cost without adding value.

## 3. Data flow in detail

One DAG run processes one day. The DAG has six tasks:

| # | Task | What it does |
|---|---|---|
| 1 | `ingest` | Downloads each hourly file `YYYY-MM-DD-H.json.gz` (streamed to disk, with retries and a size check) and uploads it unchanged to `raw/year=YYYY/month=MM/day=DD/`. |
| 2 | `to_parquet` | Reads the raw file with DuckDB (1 GB memory cap), keeps only the needed fields, drops rows missing an id/type/timestamp, writes zstd-compressed Parquet to `processed/year=…/month=…/day=…/`. |
| 3 | `load_duckdb` | Loads the day's Parquet files into `raw.events`. Deletes rows of the same source file first, so it is **idempotent**. |
| 4 | `dbt_run` | Builds staging → core → marts. |
| 5 | `dbt_test` | Runs 21 data tests. A failing test fails the run. |
| 6 | `export_marts` | Copies the three marts to Postgres for Metabase. |

Design points:

- **Idempotent everywhere.** Object keys derive from date + hour, loads delete-then-insert per source
  file, marts are rebuilt. Retries, re-runs and backfills never duplicate data.
- **Retries.** Each task retries twice with a one-minute delay.
- **`max_active_runs=1`.** DuckDB allows one writer, so two days never load at once.
- **Selectable hours.** The Airflow Variable `gharchive_hours` (`0-23`, `0-2`, `0,6,12`) controls which
  hours are loaded. `make sample` uses `0-2`; `make run` uses `0-23`.
- **Why tasks loop over hours instead of one task per hour:** Airflow's `dags backfill` command
  deadlocks on dynamically mapped tasks in 2.10, so each task loops over the day's hours.

## 4. Warehouse design

```
raw.events  ──►  staging.stg_events  ──►  core.dim_event_type
 (as loaded)      (deduplicated,           core.dim_repo
                   typed)                  core.dim_actor
                                           core.fct_events  ──►  marts.daily_event_counts
                                                                 marts.hourly_activity
                                                                 marts.top_repos
```

| Model | Grain | Purpose |
|---|---|---|
| `stg_events` | one row per event | Deduplicates on `event_id` (GH Archive can repeat events across files), drops rows without actor/repo. |
| `dim_event_type` | one row per event type | Adds a readable label (e.g. PushEvent = Code push) and a category (Code / Collaboration / Popularity / Other). |
| `dim_repo` | one row per repository | Latest known name (repos get renamed), owner, first-seen time. |
| `dim_actor` | one row per account | Latest login, bot flag, first-seen time. |
| `fct_events` | one row per event | Narrow fact table with keys to the dimensions, **sorted by date and hour** so date filters skip data. |
| `daily_event_counts` | date × event type | Feeds "share by type" and "events per day". |
| `hourly_activity` | date × hour | Feeds "activity by hour of day". |
| `top_repos` | date × repo (top 200 per day, ranked) | Feeds "top 10 repositories"; `daily_rank` gives each repository's rank within its day. |

**Why a star schema plus marts:** the fact and dimensions keep the model clean and reusable;
the marts pre-aggregate exactly what each dashboard tile needs, so dashboard queries are instant.

**Payload decision.** The GitHub `payload` object has a different shape for every event type and
makes up most of the file size. We keep only four small, widely useful fields (`action`, `ref`,
`ref_type`, commit count). The full payload remains in the raw JSON in MinIO if ever needed.

**Partitioning.** DuckDB tables cannot be partitioned, so `fct_events` is physically ordered by
`event_date, event_hour`. The data lake *is* partitioned by date (`year=/month=/day=`).

**Tests (21).** `not_null` and `unique` on all keys; `relationships` from `fct_events` to every
dimension (no orphan facts); `accepted_values` for event types (severity *warn*, so a new GitHub
event type does not break the pipeline) and for hours 0–23.

## 5. Dashboard

Four tiles, each with a title, axis labels, a description (info icon) and a one-sentence **insight**
under it (the insights describe the full 1–7 January week), and a **Date** filter connected to all of them:

| Tile | Chart | Question |
|---|---|---|
| Share of events by type | Donut | Which event types dominate? |
| Events per day | Bar | How does activity change over time? |
| Top 10 most active repositories | Horizontal bar | Which repositories are busiest? |
| Activity by hour of day (UTC) | Bar | When is the community most active? |

Screenshots: [`dashboard/screenshots/`](dashboard/screenshots/). Definition export:
[`dashboard/metabase_export.json`](dashboard/metabase_export.json).

## 6. Prerequisites

- Docker Desktop with **at least 6 GB of memory** allocated (the machine should have 8 GB).
  Close memory-heavy apps while the full backfill runs.
- `make` and `python3` (3.9+) on the host. `python3` is only used to create the dashboard.
- About **25 GB free disk** for the full 7 days (raw files ~13 GB, warehouse ~4 GB, images ~5 GB).
- Internet access (to download from data.gharchive.org and pull images).

## 7. Quick start

```bash
git clone https://github.com/mdmumtaz7480-eng/GHArchive_Pipeline.git && cd GHArchive_Pipeline
make up          # builds and starts everything (first build ~5 min)
make ps          # wait until services are Up / healthy
```

`make up` creates `.env` from `.env.example` if it does not exist. The default values work as they are
(they are for local use only; do not reuse them anywhere else).

| Service | URL | Login (from `.env.example`) |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| MinIO console | http://localhost:9001 | `minioadmin` / `minioadmin123` |
| Metabase | http://localhost:3000 | created by `make dashboard` (see `.env.example`) |

### Smoke test (about 1–2 minutes)

```bash
make sample      # loads hours 0-2 of 2024-01-01 through the whole DAG
make check       # shows loaded dates and event counts
make dashboard   # creates the Metabase dashboard; prints its URL
```

Expected: `make sample` ends with `Backfill done for DAG ... Exiting.`, `make check` shows
one date (2024-01-01) with about 450,000 events, and `make dashboard` prints
`dashboard created: http://localhost:3000/dashboard/N`.

### Full run (about 40–60 minutes)

```bash
make run         # backfills 2024-01-01 .. 2024-01-07, all 24 hours per day
make check       # 7 dates, about 29.8 million events in total
make dashboard   # (skip if you already created it; it is idempotent)
```

To load another window: `make run START=2024-02-01 END=2024-02-07`.
Progress can be followed in the Airflow UI (DAG `gharchive_pipeline`, Grid view).

### Other commands

| Command | Purpose |
|---|---|
| `make down` | Stop the stack (data is kept). |
| `make clean` | Stop and **delete all data** (volumes and the DuckDB file). |
| `make logs` | Follow container logs. |

### Run single steps manually

```bash
docker compose exec -T airflow-scheduler python -m ingestion.ingest --date 2024-01-01 --hour 0
docker compose exec -T airflow-scheduler python -m processing.to_parquet --date 2024-01-01 --hour 0
docker compose exec -T airflow-scheduler python -m processing.load_duckdb --date 2024-01-01 --hour 0
docker compose exec -T airflow-scheduler /opt/dbt-venv/bin/dbt run  --project-dir /opt/airflow/dbt_project --profiles-dir /opt/airflow/dbt_project
docker compose exec -T airflow-scheduler /opt/dbt-venv/bin/dbt test --project-dir /opt/airflow/dbt_project --profiles-dir /opt/airflow/dbt_project
docker compose exec -T airflow-scheduler python -m processing.export_marts
```

## 8. Repository layout

```
.
├── docker-compose.yml        # Postgres, MinIO, Airflow, Metabase (memory-capped for 8 GB laptops)
├── Makefile                  # up / sample / run / check / dashboard / down / clean
├── .env.example              # settings (copied to .env by `make up`)
├── docker/                   # Airflow image (pipeline libs + dbt venv), Postgres init script
├── airflow/dags/             # gharchive_pipeline.py (the DAG)
├── ingestion/                # download + upload to MinIO raw zone
├── processing/               # JSON→Parquet, DuckDB load, mart export to Postgres
├── dbt_project/              # models (staging, core, marts), tests, profile, macros
├── dashboard/                # Metabase setup script, export, screenshots
├── warehouse/                # DuckDB file (git-ignored)
└── report/                   # report PDF and architecture diagram
```

## 9. Troubleshooting (problems we hit)

| Symptom | Cause and fix |
|---|---|
| `no configuration file provided: not found` | Run `docker compose` / `make` from the project folder. |
| `failed to connect to the docker API` | Docker Desktop is not running; start it. |
| `variable is not set` warnings | `.env` is missing; run `make up` (it creates it). |
| dbt: `Out of Memory Error` or exit 137 | Give Docker more memory (≥ 6 GB). The scheduler container is capped at 3 GB and DuckDB at 1.5 GB in `dbt_project/profiles.yml`. |
| `Could not set lock on file` | DuckDB allows one process at a time; wait for the running DAG to finish. |
| Backfill says "deadlocked" after a design change | Stale task instances from an older DAG version: `docker compose restart airflow-scheduler`, then `airflow dags delete -y gharchive_pipeline`, then rerun. |
| MinIO image will not pull | Official `minio/minio` images are no longer published; the compose file uses Chainguard's build pinned by digest. |

## 10. Limitations and possible extensions

- `top_repos` keeps each day's top 200 repositories, so a top-10 over a date range is approximate if a
  repository is outside the daily top 200 on some days.
- Several of the most active repositories look automated (bots); a bot filter would give a more
  human-centred ranking.
- Three copies of the events (raw, staging, fact) make the DuckDB file large (~4 GB for 7 days);
  dbt incremental models would avoid rebuilding everything on each run.
- Only date and hour are partitioned in the lake; the dashboard shows UTC time.
- Optional upgrades: incremental dbt models, running on a cloud warehouse (BigQuery) and object
  store (S3/GCS), alerting on failed runs, richer payload fields (stars per language, PR merge times).

## 11. Data source and licence note

Data: [GH Archive](https://www.gharchive.org), public GitHub events. Events contain public usernames
and repository names; the dashboard only shows aggregate counts and public repository names.
