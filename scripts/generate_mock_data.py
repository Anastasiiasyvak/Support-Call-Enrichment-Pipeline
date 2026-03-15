import json
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import mysql.connector
from faker import Faker


DB_CONFIG = dict(
    host="mysql",
    port=3306,
    user="airflow",
    password="airflow",
    database="support_call_centre",
)

JSON_OUTPUT_DIR = Path(__file__).parent.parent / "telephony_json"
JSON_OUTPUT_DIR.mkdir(exist_ok=True)

TEAMS = ["Tier-1 Support", "Tier-2 Support", "Billing", "Technical", "Onboarding"]
ROLES = ["Agent", "Senior Agent", "Team Lead", "Specialist", "Analyst"]
DIRECTIONS = ["inbound", "outbound"]
STATUSES = ["answered", "missed", "voicemail", "transferred"]
PHONE_PREFIXES = ["+380", "+1", "+44", "+49", "+33"]

fake = Faker()
random.seed(42)

DESCRIPTIONS = [
    "Customer inquired about subscription renewal; issue resolved after verifying account details.",
    "Caller reported billing discrepancy; escalated to Tier-2 for further investigation.",
    "Outbound follow-up call regarding open ticket #4821; customer confirmed resolution.",
    "Technical issue with login credentials; agent guided user through password reset flow.",
    "Customer requested cancellation; retention offer presented, outcome: pending.",
    "Inbound call about product onboarding; screen-sharing session arranged for next day.",
    "Agent handled complaint about delayed shipment; refund initiated after verification.",
    "Missed call — no voicemail left. Scheduled auto-callback for next business hour.",
    "Customer transferred to billing team after identifying payment method mismatch.",
    "Support call for API integration questions; documentation links shared via email.",
    "Voicemail received: customer requests callback about enterprise plan pricing.",
    "Customer reported intermittent service outage; incident #990 logged and prioritised.",
    "Onboarding session completed successfully; customer activated all required features.",
    "Agent de-escalated frustrated customer; 10% discount coupon issued as goodwill.",
    "Technical diagnostics performed remotely; issue traced to client-side firewall rules.",
]


def gen_phone() -> str:
    prefix = random.choice(PHONE_PREFIXES)
    digits = "".join([str(random.randint(0, 9)) for _ in range(9)])
    return f"{prefix}{digits}"


def insert_employees(cursor) -> list[int]:
    ids = []
    for i in range(50):
        full_name = fake.name()
        first, *rest = full_name.split()
        email = f"{first.lower()}.{rest[-1].lower()}{i}@support.example.com"
        cursor.execute(
            """
            INSERT INTO employees (full_name, team, role, hire_date, email, is_active)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                full_name,
                random.choice(TEAMS),
                random.choice(ROLES),
                fake.date_between(start_date="-5y", end_date="-30d"),
                email,
                1,
            ),
        )
        ids.append(cursor.lastrowid)
    print(f"Inserted {len(ids)} employees")
    return ids


def insert_calls(cursor, employee_ids: list[int]) -> list[str]:
    now = datetime.utcnow()
    call_ids = []

    for _ in range(120):
        call_id = str(uuid.uuid4())
        emp_id = random.choice(employee_ids)
        hours_ago = random.uniform(0, 48)
        call_time = now - timedelta(hours=hours_ago)

        cursor.execute(
            """
            INSERT IGNORE INTO calls
                (call_id, employee_id, call_time, phone, direction, status)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                call_id,
                emp_id,
                call_time.strftime("%Y-%m-%d %H:%M:%S"),
                gen_phone(),
                random.choice(DIRECTIONS),
                random.choice(STATUSES),
            ),
        )
        call_ids.append(call_id)

    print(f"Inserted {len(call_ids)} calls")
    return call_ids


def write_telephony_json(call_ids: list[str]) -> None:
    written = 0
    for call_id in call_ids:
        payload = {
            "call_id": call_id,
            "duration_sec": random.randint(0, 1800),
            "short_description": random.choice(DESCRIPTIONS),
            "provider": "MockTelephony v1.0",
            "fetched_at": datetime.utcnow().isoformat() + "Z",
        }
        out_path = JSON_OUTPUT_DIR / f"{call_id}.json"
        out_path.write_text(json.dumps(payload, indent=2, ensure_ascii=False))
        written += 1

    print(f"Wrote {written} telephony JSON files → {JSON_OUTPUT_DIR}")


def main():
    print("Connecting to MySQL …")
    conn = mysql.connector.connect(**DB_CONFIG)
    cursor = conn.cursor()

    print("Inserting employees …")
    emp_ids = insert_employees(cursor)
    conn.commit()

    print("Inserting calls …")
    call_ids = insert_calls(cursor, emp_ids)
    conn.commit()

    cursor.close()
    conn.close()

    print("Writing telephony JSON files …")
    write_telephony_json(call_ids)

    print("\nMock data generation complete.")


if __name__ == "__main__":
    main()
