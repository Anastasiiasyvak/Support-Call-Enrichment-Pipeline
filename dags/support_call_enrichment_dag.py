import json
import logging
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

log = logging.getLogger(__name__)

MYSQL_CONN_ID = "mysql_support_calls"
TELEPHONY_JSON_DIR = Variable.get("telephony_json_dir", default_var="/opt/airflow/telephony_json")
DUCKDB_PATH = Variable.get("duckdb_path", default_var="/opt/airflow/duckdb_output/support_calls.duckdb")
WATERMARK_KEY = "support_calls_last_loaded_time"
WATERMARK_DEFAULT = "2000-01-01 00:00:00"


def on_failure_callback(context):
    log.error(
        "DAG FAILURE | dag=%s | task=%s | execution_date=%s",
        context["dag"].dag_id,
        context["task_instance"].task_id,
        context["execution_date"],
    )


default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_failure_callback,
}

with DAG(
    dag_id="support_call_enrichment",
    description="Hourly enrichment of support calls: MySQL -> JSON -> DuckDB",
    default_args=default_args,
    schedule_interval="@hourly",
    start_date=days_ago(2),
    catchup=True,
    max_active_runs=1,
) as dag:


    def detect_new_calls(**context):
        watermark = Variable.get(WATERMARK_KEY, default_var=WATERMARK_DEFAULT)
        log.info("Current watermark: %s", watermark)

        conn_obj = BaseHook.get_connection(MYSQL_CONN_ID)
        import mysql.connector
        conn = mysql.connector.connect(
            host=conn_obj.host,
            port=conn_obj.port or 3306,
            user=conn_obj.login,
            password=conn_obj.password,
            database=conn_obj.schema,
        )
        cursor = conn.cursor(dictionary=True)

        query = """
            SELECT
                c.call_id,
                c.employee_id,
                c.call_time,
                c.phone,
                c.direction,
                c.status,
                e.full_name  AS employee_name,
                e.team       AS employee_team,
                e.role       AS employee_role,
                e.hire_date  AS employee_hire_date
            FROM calls c
            JOIN employees e ON e.employee_id = c.employee_id
            WHERE c.call_time > %s
            ORDER BY c.call_time ASC
        """
        cursor.execute(query, (watermark,))
        rows = cursor.fetchall()
        cursor.close()
        conn.close()

        for r in rows:
            for k, v in r.items():
                if hasattr(v, "isoformat"):
                    r[k] = str(v)

        log.info("New calls detected: %d", len(rows))
        context["ti"].xcom_push(key="new_calls", value=rows)
        return rows

    task_detect = PythonOperator(
        task_id="detect_new_calls",
        python_callable=detect_new_calls,
    )

    def load_telephony_details(**context):
        ti = context["ti"]
        new_calls = ti.xcom_pull(task_ids="detect_new_calls", key="new_calls") or []

        if not new_calls:
            log.info("No new calls — nothing to enrich.")
            ti.xcom_push(key="telephony_records", value=[])
            return []

        json_dir = Path(TELEPHONY_JSON_DIR)
        records = []
        rejected = 0

        for call in new_calls:
            call_id = call["call_id"]
            json_path = json_dir / f"{call_id}.json"

            if not json_path.exists():
                log.warning("Missing JSON for call_id=%s (skipped)", call_id)
                rejected += 1
                continue

            try:
                payload = json.loads(json_path.read_text(encoding="utf-8"))
            except json.JSONDecodeError as exc:
                log.error("Invalid JSON for call_id=%s: %s (skipped)", call_id, exc)
                rejected += 1
                continue

            required = {"call_id", "duration_sec", "short_description"}
            if required - payload.keys():
                log.error("JSON missing fields for call_id=%s (skipped)", call_id)
                rejected += 1
                continue

            if not isinstance(payload["duration_sec"], (int, float)) or payload["duration_sec"] < 0:
                log.error("Invalid duration_sec for call_id=%s (skipped)", call_id)
                rejected += 1
                continue

            records.append({
                "call_id": payload["call_id"],
                "duration_sec": int(payload["duration_sec"]),
                "short_description": str(payload["short_description"]),
            })

        log.info("Telephony | parsed_ok=%d | rejected=%d", len(records), rejected)
        ti.xcom_push(key="telephony_records", value=records)
        return records

    task_telephony = PythonOperator(
        task_id="load_telephony_details",
        python_callable=load_telephony_details,
    )


    def transform_and_load_duckdb(**context):
        ti = context["ti"]
        new_calls = ti.xcom_pull(task_ids="detect_new_calls", key="new_calls") or []
        telephony_records = ti.xcom_pull(task_ids="load_telephony_details", key="telephony_records") or []

        if not new_calls:
            log.info("No new calls to load — skipping.")
            return

        tele_map = {r["call_id"]: r for r in telephony_records}

        enriched_rows = []
        for call in new_calls:
            tele = tele_map.get(call["call_id"])
            if tele is None:
                continue
            enriched_rows.append((
                call["call_id"],
                call["employee_id"],
                call["employee_name"],
                call["employee_team"],
                call["employee_role"],
                call["employee_hire_date"],
                call["call_time"],
                call["phone"],
                call["direction"],
                call["status"],
                tele["duration_sec"],
                tele["short_description"],
                datetime.utcnow().isoformat(),
            ))

        if not enriched_rows:
            log.info("Nothing to upsert into DuckDB.")
            return

        db_path = Path(DUCKDB_PATH)
        db_path.parent.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(str(db_path))

        con.execute("""
            CREATE TABLE IF NOT EXISTS support_call_enriched (
                call_id            VARCHAR PRIMARY KEY,
                employee_id        INTEGER NOT NULL,
                employee_name      VARCHAR,
                employee_team      VARCHAR,
                employee_role      VARCHAR,
                employee_hire_date VARCHAR,
                call_time          TIMESTAMP,
                phone              VARCHAR,
                direction          VARCHAR,
                status             VARCHAR,
                duration_sec       INTEGER CHECK (duration_sec >= 0),
                short_description  TEXT,
                loaded_at          TIMESTAMP
            )
        """)

        con.executemany(
            "INSERT OR REPLACE INTO support_call_enriched VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            enriched_rows,
        )

        total = con.execute("SELECT COUNT(*) FROM support_call_enriched").fetchone()[0]
        log.info("DuckDB now has %d total rows", total)
        con.close()

        latest = max(r["call_time"] for r in new_calls)
        Variable.set(WATERMARK_KEY, latest)
        log.info("Watermark updated to: %s", latest)

    task_load = PythonOperator(
        task_id="transform_and_load_duckdb",
        python_callable=transform_and_load_duckdb,
    )

    task_detect >> task_telephony >> task_load