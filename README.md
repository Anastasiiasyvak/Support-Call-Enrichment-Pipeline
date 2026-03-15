# Support Call Enrichment Pipeline

> Hourly Airflow DAG that reads new support calls from MySQL, enriches them with telephony metadata from JSON mock-API files and loads the result into DuckDB for analytics

---

## Project Structure

```
airflow_project/
- dags/support_call_enrichment_dag.py - Main Airflow DAG
- sql/01_create_tables.sql - MySQL table definitions
- scripts/generate_mock_data.py - Generates MySQL data + JSON files
- telephony_json/ - One JSON file per call_id
- duckdb_output/support_calls.duckdb - Final analytical database
- docker-compose.yml - MySQL + Airflow in Docker
- README.md
```

---

## Quick Start

```bash
# 1. Start MySQL + Airflow
docker-compose up -d

# 2. Generate test data (50 employees + 120 calls + JSON files)
docker exec support_airflow python /opt/airflow/scripts/generate_mock_data.py

# 3. Open Airflow UI
# http://localhost:8080  →  login: admin / password: admin
```

---

## How the DAG Works

### Schedule

```python
schedule_interval="@hourly"  
```

### Task Flow

```
detect_new_calls  -  load_telephony_details  -  transform_and_load_duckdb
```

---

### Task 1 - `detect_new_calls`

- Connects to MySQL via Airflow Connection (no hardcoded credentials)
- Reads the watermark - timestamp of the last successful load
- Queries only new calls: `WHERE call_time > watermark`
- JOINs with `employees` table to fetch employee details
- Pushes the list of new calls via XCom

---

### Task 2 - `load_telephony_details`

- Pulls new calls list from XCom
- For each `call_id` reads the corresponding JSON file
- Validates required fields: `call_id`, `duration_sec`, `short_description`
- Data quality check: `duration_sec >= 0`
- Logs how many files were parsed and how many were rejected
- Pushes validated records via XCom

---

### Task 3 - `transform_and_load_duckdb`

- Pulls data from both previous tasks
- Joins MySQL data + JSON data by `call_id`
- Writes to DuckDB using `INSERT OR REPLACE` (no duplicates)
- Logs total row count in the table
- Updates watermark only after successful write

---

## Incremental Logic (Watermark)

| Step | Action |
|------|--------|
| Read | `Variable.get("support_calls_last_loaded_time")` |
| Query | `WHERE call_time > {watermark}` |
| Update | `Variable.set(...)` only after successful DuckDB load |

> Default watermark: `2000-01-01 00:00:00` → first run loads all data

---

## Airflow Connections

Credentials are never hardcoded in the DAG. Connection is used like this:

```python
conn_obj = BaseHook.get_connection("mysql_support_calls")
```

The connection is created automatically when the Docker container starts

---

## Idempotency

- `INSERT OR REPLACE` - re-running the DAG with the same data never creates duplicates
- Watermark is updated only after a successful load - so if the DAG fails, the next run safely retries from the same point

---

## Bonus Points 

### Data Quality 

| Check | Where |
|-------|-------|
| `duration_sec >= 0` | Task 2 validation + DuckDB `CHECK` constraint |
| Employee exists | Guaranteed by `JOIN` in MySQL query (Task 1) |
| Required JSON fields present | Validated in Task 2 with error logging |

### Observability 

```python
log.info("New calls detected: %d", len(rows))
log.info("Telephony | parsed_ok=%d | rejected=%d", len(records), rejected)
log.info("DuckDB now has %d total rows", total)
log.warning("Missing JSON for call_id=%s (skipped)", call_id)
log.error("Invalid JSON for call_id=%s: %s (skipped)", call_id, exc)
```

### Backfill-Friendly 

```python
start_date=days_ago(2),  # deterministic start date
catchup=True,            # Airflow catches up missed intervals
max_active_runs=1,       # prevents watermark conflicts
```

### Retry & Alert Strategy 

```python
default_args = {
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_failure_callback,
}
```

> `on_failure_callback` logs DAG name, task name and execution date on every failure

---

## DuckDB Output Schema

```sql
CREATE TABLE support_call_enriched (
    call_id            VARCHAR PRIMARY KEY,
    employee_id        INTEGER NOT NULL,
    employee_name      VARCHAR,
    employee_team      VARCHAR,
    employee_role      VARCHAR,
    employee_hire_date VARCHAR,
    call_time          TIMESTAMP,
    phone              VARCHAR,
    direction          VARCHAR,    -- inbound / outbound
    status             VARCHAR,    -- answered / missed / voicemail / transferred
    duration_sec       INTEGER CHECK (duration_sec >= 0),
    short_description  TEXT,       -- LLM-style summary (mocked)
    loaded_at          TIMESTAMP
)
```

---

## Telephony JSON Format

```json
{
  "call_id": "3fae53d5-48e9-4cb9-aafd-ed694f2bd7fb",
  "duration_sec": 459,
  "short_description": "Caller reported billing discrepancy; escalated to Tier-2.",
  "provider": "MockTelephony v1.0",
  "fetched_at": "2026-03-15T15:53:58Z"
}
```

> One file per `call_id`, filename: `<call_id>.json`

---

