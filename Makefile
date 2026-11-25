.PHONY: up down run sample dashboard check logs ps clean

# Backfill window (override: make run START=2024-02-01 END=2024-02-07)
START ?= 2024-01-01
END   ?= 2024-01-07
AF     = docker compose exec -T airflow-scheduler airflow
BACKFILL = $(AF) dags backfill --reset-dagruns --yes -s $(START) -e $(END) gharchive_pipeline

up:
	@test -f .env || cp .env.example .env
	docker compose up -d --build
	@echo ""
	@echo "Airflow : http://localhost:8080  (admin / admin)"
	@echo "MinIO   : http://localhost:9001  (minioadmin / minioadmin123)"
	@echo "Metabase: http://localhost:3000"

# Quick smoke test: first 3 hours of START only (a few minutes)
sample:
	$(AF) variables set gharchive_hours 0-2
	$(AF) dags backfill --reset-dagruns --yes -s $(START) -e $(START) gharchive_pipeline

# Full run: all 24 hours for every day START..END (about 5 min per day)
run:
	$(AF) variables set gharchive_hours 0-23
	$(BACKFILL)

# Create the Metabase connection, 4 tiles and the date filter (needs python3 on the host)
dashboard:
	python3 dashboard/setup_metabase.py

# Print a summary of what is in the warehouse
check:
	docker compose exec -T airflow-scheduler python -c "import duckdb; c=duckdb.connect('/opt/airflow/warehouse/gharchive.duckdb', read_only=True); print(c.sql('select event_date, sum(event_count) as events from marts.daily_event_counts group by 1 order by 1'))"

logs:
	docker compose logs -f --tail=100

ps:
	docker compose ps -a

down:
	docker compose down

# Full reset: removes containers AND volumes (all data lost)
clean:
	docker compose down -v
	rm -f warehouse/*.duckdb warehouse/*.wal
