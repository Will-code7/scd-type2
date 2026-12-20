import csv
import os
import time
from pathlib import Path

import psycopg2
from psycopg2.extras import RealDictCursor

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "warehouse"),
    "user": os.getenv("DB_USER", "student"),
    "password": os.getenv("DB_PASSWORD", "student123"),
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS cdc_events (
    event_id SERIAL PRIMARY KEY,
    customer_id INTEGER NOT NULL,
    customer_name VARCHAR(100) NOT NULL,
    email VARCHAR(150) NOT NULL,
    city VARCHAR(100) NOT NULL,
    changed_at TIMESTAMP NOT NULL,
    processed BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE (customer_id, changed_at)
);

CREATE TABLE IF NOT EXISTS dim_customer (
    customer_version_id SERIAL PRIMARY KEY,
    customer_id INTEGER NOT NULL,
    customer_name VARCHAR(100) NOT NULL,
    email VARCHAR(150) NOT NULL,
    city VARCHAR(100) NOT NULL,
    valid_from TIMESTAMP NOT NULL,
    valid_to TIMESTAMP,
    is_current BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE INDEX IF NOT EXISTS idx_dim_customer_current
ON dim_customer(customer_id) WHERE is_current = TRUE;
"""

def connect():
    for attempt in range(30):
        try:
            return psycopg2.connect(**DB_CONFIG)
        except psycopg2.OperationalError:
            if attempt == 29:
                raise
            print("Waiting for database...")
            time.sleep(2)

def load_events(cur):
    path = Path("data/customer_changes.csv")
    with path.open(newline="", encoding="utf-8") as csvfile:
        reader = csv.DictReader(csvfile)
        for row in reader:
            cur.execute(
                """
                INSERT INTO cdc_events
                    (customer_id, customer_name, email, city, changed_at)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (customer_id, changed_at) DO NOTHING
                """,
                (
                    int(row["customer_id"]),
                    row["customer_name"].strip(),
                    row["email"].strip().lower(),
                    row["city"].strip(),
                    row["changed_at"],
                ),
            )

def apply_changes(cur):
    cur.execute("""
        SELECT event_id, customer_id, customer_name, email, city, changed_at
        FROM cdc_events
        WHERE processed = FALSE
        ORDER BY changed_at, event_id
        FOR UPDATE
    """)
    events = cur.fetchall()

    for event in events:
        cur.execute("""
            SELECT customer_version_id, customer_name, email, city
            FROM dim_customer
            WHERE customer_id = %s AND is_current = TRUE
            FOR UPDATE
        """, (event["customer_id"],))
        current = cur.fetchone()

        new_values = (
            event["customer_name"],
            event["email"],
            event["city"],
        )

        if current is None:
            cur.execute("""
                INSERT INTO dim_customer
                    (customer_id, customer_name, email, city, valid_from)
                VALUES (%s, %s, %s, %s, %s)
            """, (event["customer_id"], *new_values, event["changed_at"]))
            print(f"Created first version for customer {event['customer_id']}")

        else:
            old_values = (
                current["customer_name"],
                current["email"],
                current["city"],
            )
            if old_values != new_values:
                cur.execute("""
                    UPDATE dim_customer
                    SET valid_to = %s, is_current = FALSE
                    WHERE customer_version_id = %s
                """, (event["changed_at"], current["customer_version_id"]))

                cur.execute("""
                    INSERT INTO dim_customer
                        (customer_id, customer_name, email, city, valid_from)
                    VALUES (%s, %s, %s, %s, %s)
                """, (event["customer_id"], *new_values, event["changed_at"]))
                print(f"Added new version for customer {event['customer_id']}")
            else:
                print(f"No attribute change for customer {event['customer_id']}")

        cur.execute(
            "UPDATE cdc_events SET processed = TRUE WHERE event_id = %s",
            (event["event_id"],),
        )

def show_results(cur):
    cur.execute("""
        SELECT customer_id, customer_name, email, city,
               valid_from, valid_to, is_current
        FROM dim_customer
        ORDER BY customer_id, valid_from
    """)
    rows = cur.fetchall()

    print("\\nCUSTOMER HISTORY (SCD TYPE 2)")
    print("-" * 105)
    for row in rows:
        print(
            f"ID: {row['customer_id']} | {row['customer_name']} | "
            f"{row['email']} | {row['city']} | "
            f"From: {row['valid_from']} | To: {row['valid_to']} | "
            f"Current: {row['is_current']}"
        )
    print("-" * 105)

def main():
    conn = connect()
    try:
        with conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(SCHEMA)
                load_events(cur)
                apply_changes(cur)
                show_results(cur)
        print("\\nPipeline completed successfully.")
    finally:
        conn.close()

if __name__ == "__main__":
    main()
