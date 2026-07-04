"""
Fleet Telemetry Consumer
-------------------------
Reads truck telemetry events from Kafka and writes them into DuckDB using
micro-batching: flush every BATCH_SIZE messages OR every BATCH_TIMEOUT
seconds, whichever comes first. This is the core engineering reason a
Kafka consumer exists between the stream and the database -- writing one
row at a time to DuckDB per message would be needlessly slow and would
fight the database's columnar, batch-oriented design.

At write time, a simple anomaly flag is computed: temperature_alert is
True if a reefer truck's temperature drifts outside a safe range.

After each flush, the table is also exported to a Parquet file using an
atomic write (temp file + rename). The dashboard reads THIS Parquet file
instead of the DuckDB file directly. This sidesteps a real limitation on
Windows: DuckDB's one-writer/many-readers concurrency relies on advisory
file locking that Windows doesn't honor the same way Linux/macOS do, so a
dashboard process trying to open the same .duckdb file the consumer is
writing to will intermittently fail with "file already open" errors no
matter how briefly the write connection is held. Plain file reads of a
Parquet file don't take an exclusive lock, and the atomic rename means a
reader never sees a partially-written file.

Usage:
    python consumer.py
"""

import json
import os
import time

import duckdb
import pandas as pd
from kafka import KafkaConsumer

def safe_replace(src, dst, retries=10, delay=0.2):
    for _ in range(retries):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            time.sleep(delay)
    raise RuntimeError(f"Failed to replace {src} -> {dst}")

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "fleet-events"
GROUP_ID = "fleet-consumer-group"

DB_PATH = "fleet_data.duckdb"
TABLE_NAME = "fleet_events"

PARQUET_PATH = "fleet_events.parquet"
PARQUET_TMP_PATH = "fleet_events.parquet.tmp"
PARQUET_EXPORT_ROW_LIMIT = 50_000  # keep the exported file from growing unbounded

BATCH_SIZE = 20
BATCH_TIMEOUT_SECONDS = 3.0

# Safe temperature range for refrigerated cargo (Fahrenheit)
TEMP_MIN, TEMP_MAX = 33.0, 39.0


def ensure_table(con: duckdb.DuckDBPyConnection):
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
            truck_id VARCHAR,
            event_time TIMESTAMP,
            lat DOUBLE,
            lon DOUBLE,
            speed_mph DOUBLE,
            temperature_f DOUBLE,
            fuel_level_pct DOUBLE,
            status VARCHAR,
            temperature_alert BOOLEAN
        )
        """
    )


def export_to_parquet(con: duckdb.DuckDBPyConnection):
    con.execute(
        f"""
        COPY (
            SELECT * FROM {TABLE_NAME}
            ORDER BY event_time DESC
            LIMIT {PARQUET_EXPORT_ROW_LIMIT}
        ) TO '{PARQUET_TMP_PATH}' (FORMAT PARQUET)
        """
    )

    safe_replace(PARQUET_TMP_PATH, PARQUET_PATH)


def flush_batch(batch: list):
    """
    Opens a fresh write connection, inserts the batch, exports to Parquet,
    and closes the connection -- rather than holding a connection open for
    the consumer's whole lifetime.
    """
    if not batch:
        return

    df = pd.DataFrame(batch)
    df["event_time"] = pd.to_datetime(df["event_time"])
    df["temperature_alert"] = (df["temperature_f"] < TEMP_MIN) | (
        df["temperature_f"] > TEMP_MAX
    )

    con = duckdb.connect(DB_PATH)
    ensure_table(con)
    con.register("batch_df", df)
    con.execute(f"INSERT INTO {TABLE_NAME} SELECT * FROM batch_df")
    con.unregister("batch_df")
    export_to_parquet(con)
    con.close()

    n_alerts = int(df["temperature_alert"].sum())
    print(f"flushed {len(df)} events ({n_alerts} temperature alerts)")



def main():
    # One-time table creation; the write connection used here is closed
    # immediately afterward so it doesn't sit open for the whole run.
    con = duckdb.connect(DB_PATH)
    ensure_table(con)
    con.close()

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        consumer_timeout_ms=1000,  # allows the loop below to check the timeout regularly
    )

    print(f"Consuming from topic '{TOPIC}', writing to '{DB_PATH}'. Ctrl+C to stop.")

    batch = []
    last_flush = time.time()

    try:
        while True:
            for message in consumer:
                batch.append(message.value)
                if len(batch) >= BATCH_SIZE:
                    flush_batch(batch)
                    batch = []
                    last_flush = time.time()

            # consumer_timeout_ms fired with no new messages; check the time-based flush
            if batch and (time.time() - last_flush) >= BATCH_TIMEOUT_SECONDS:
                flush_batch(batch)
                batch = []
                last_flush = time.time()

    except KeyboardInterrupt:
        print("\nStopping consumer.")
    finally:
        flush_batch(batch)  # don't lose a partial batch on shutdown
        consumer.close()


if __name__ == "__main__":
    main()