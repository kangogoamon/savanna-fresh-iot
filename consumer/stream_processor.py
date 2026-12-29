
import sys
from pathlib import Path

# Make the project root available for imports.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

import json
import os
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Consumer
from dotenv import load_dotenv
from notifications.alert_notifier import send_temperature_alert
from database.db import get_connection

load_dotenv(override=True)

# Configuration
BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
)
TOPIC = os.getenv("KAFKA_TOPIC", "temperature-events")
GROUP_ID = os.getenv(
    "KAFKA_GROUP_ID", "savanna-temperature-consumer"
)

THRESHOLD = float(os.getenv("TEMPERATURE_THRESHOLD", "8.0"))
WINDOW_MINUTES = int(os.getenv("WINDOW_MINUTES", "5"))
ALLOWED_LATENESS_MINUTES = 2

WINDOW_SECONDS = WINDOW_MINUTES * 60
MAX_BREACH_GAP_SECONDS = 30

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})


def parse_timestamp(value):
    """Parse an ISO timestamp and normalize it to UTC."""
    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    return timestamp.astimezone(timezone.utc)


def get_window(event_time):
    """Calculate the five-minute tumbling window."""
    epoch = event_time.timestamp()

    start_epoch = (
        int(epoch // WINDOW_SECONDS) * WINDOW_SECONDS
    )

    window_start = datetime.fromtimestamp(
        start_epoch, tz=timezone.utc
    )

    window_end = window_start + timedelta(
        seconds=WINDOW_SECONDS
    )

    return window_start, window_end


def ensure_processor_columns(connection):
    """Add finalization fields to the aggregate table."""
    with connection.cursor() as cursor:
        cursor.execute("""
            ALTER TABLE temperature_aggregates
            ADD COLUMN IF NOT EXISTS is_final
            BOOLEAN NOT NULL DEFAULT FALSE
        """)

        cursor.execute("""
            ALTER TABLE temperature_aggregates
            ADD COLUMN IF NOT EXISTS finalized_at
            TIMESTAMPTZ
        """)

    connection.commit()


def load_max_event_times(connection):
    """Restore event-time progress after a consumer restart."""
    result = {}

    with connection.cursor() as cursor:
        cursor.execute("""
            SELECT sensor_id, MAX(event_time)
            FROM sensor_events
            GROUP BY sensor_id
        """)

        for sensor_id, max_time in cursor.fetchall():
            if max_time:
                if max_time.tzinfo is None:
                    max_time = max_time.replace(
                        tzinfo=timezone.utc
                    )
                result[sensor_id] = max_time

    return result


def update_aggregate(cursor, event, event_time):
    """Insert or update a sensor's five-minute aggregate."""
    window_start, window_end = get_window(event_time)

    temperature = event["temperature"]

    cursor.execute("""
        INSERT INTO temperature_aggregates (
            sensor_id,
            window_start,
            window_end,
            average_temperature,
            min_temperature,
            max_temperature,
            event_count
        )
        VALUES (%s, %s, %s, %s, %s, %s, 1)

        ON CONFLICT (sensor_id, window_start)
        DO UPDATE SET
            average_temperature = (
                (
                    temperature_aggregates.average_temperature
                    * temperature_aggregates.event_count
                ) + EXCLUDED.average_temperature
            ) / (
                temperature_aggregates.event_count
                + EXCLUDED.event_count
            ),

            min_temperature = LEAST(
                temperature_aggregates.min_temperature,
                EXCLUDED.min_temperature
            ),

            max_temperature = GREATEST(
                temperature_aggregates.max_temperature,
                EXCLUDED.max_temperature
            ),

            event_count = (
                temperature_aggregates.event_count
                + EXCLUDED.event_count
            ),

            is_final = FALSE,
            finalized_at = NULL
    """, (
        event["sensor_id"],
        window_start,
        window_end,
        temperature,
        temperature,
        temperature
    ))

    return window_start, window_end


def finalize_windows(cursor, sensor_id, watermark):
    """Finalize windows whose end time has passed the watermark."""
    cursor.execute("""
        UPDATE temperature_aggregates
        SET
            is_final = TRUE,
            finalized_at = NOW()
        WHERE sensor_id = %s
          AND window_end <= %s
          AND is_final = FALSE
    """, (sensor_id, watermark))




def check_sustained_temperature(
    cursor, sensor_id, event_time, temperature
):
    """
    Detect an approximately five-minute sustained temperature breach.
    Excludes deliberately backdated test events.
    """

    if temperature <= THRESHOLD:
        cursor.execute("""
            UPDATE temperature_alerts
            SET resolved_at = NOW()
            WHERE sensor_id = %s
              AND alert_type = 'HIGH_TEMPERATURE_5_MIN'
              AND resolved_at IS NULL
        """, (sensor_id,))
        return

    start_time = event_time - timedelta(minutes=5)

    cursor.execute("""
        SELECT
            COUNT(*),
            COUNT(*) FILTER (
                WHERE temperature <= %s
            ),
            MIN(event_time),
            MAX(event_time),
            MAX(gap)
        FROM (
            SELECT
                event_time,
                temperature,
                event_time - LAG(event_time) OVER (
                    ORDER BY event_time
                ) AS gap
            FROM sensor_events
            WHERE sensor_id = %s
              AND event_time >= %s
              AND event_time <= %s
              AND is_late_test_event = FALSE
        ) readings
    """, (
        THRESHOLD,
        sensor_id,
        start_time,
        event_time
    ))

    count, below_count, first_time, last_time, max_gap = (
        cursor.fetchone()
    )

    if first_time is None or last_time is None:
        return

    coverage_ok = (
        first_time <= start_time + timedelta(seconds=20)
        and last_time - first_time >= timedelta(seconds=270)
    )

    no_large_gaps = (
        max_gap is None
        or max_gap <= timedelta(
            seconds=MAX_BREACH_GAP_SECONDS
        )
    )

    sustained = (
        count >= 14
        and below_count == 0
        and coverage_ok
        and no_large_gaps
    )

    if not sustained:
        return

    cursor.execute("""
        SELECT id
        FROM temperature_alerts
        WHERE sensor_id = %s
          AND alert_type = 'HIGH_TEMPERATURE_5_MIN'
          AND resolved_at IS NULL
        LIMIT 1
    """, (sensor_id,))

    if cursor.fetchone():
        return

    message = (
        f"CRITICAL: {sensor_id} has remained above "
        f"{THRESHOLD} C for approximately five minutes. "
        f"Latest reading: {temperature} C."
    )

    cursor.execute("""
        INSERT INTO temperature_alerts (
            sensor_id,
            alert_type,
            temperature,
            alert_message
        )
        VALUES (%s, %s, %s, %s)
    """, (
        sensor_id,
        "HIGH_TEMPERATURE_5_MIN",
        temperature,
        message
    ))

    print("\n!!! TEMPERATURE ALERT !!!")
    print(message)
    print("!!!!!!!!!!!!!!!!!!!!!!!!!!\n")

    send_temperature_alert(
        sensor_id=sensor_id,
        temperature=temperature,
        message=message
    )


def process_event(connection, event, max_event_times):
    """Persist and process one event in a database transaction."""
    event_id = event["event_id"]
    sensor_id = event["sensor_id"]
    temperature = float(event["temperature"])
    event_time = parse_timestamp(event["event_time"])

    with connection.cursor() as cursor:

        # Insert event idempotently.
        cursor.execute("""
            INSERT INTO sensor_events (
                event_id,
                sensor_id,
                event_time,
                emitted_at,
                temperature,
                is_late_test_event
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
        """, (
            event_id,
            sensor_id,
            event_time,
            parse_timestamp(event["emitted_at"]),
            temperature,
            event.get("is_late_test_event", False)
        ))

        inserted = cursor.fetchone()

        # Already processed: don't count it twice.
        if not inserted:
            return "duplicate"

        previous_max = max_event_times.get(sensor_id)

        # Watermark-based late event detection.
        if previous_max is not None:
            watermark = previous_max - timedelta(
                minutes=ALLOWED_LATENESS_MINUTES
            )

            if event_time < watermark:
                cursor.execute("""
                    INSERT INTO late_events (
                        event_id,
                        sensor_id,
                        event_time,
                        reason
                    )
                    VALUES (%s, %s, %s, %s)
                """, (
                    event_id,
                    sensor_id,
                    event_time,
                    "Event arrived behind the allowed lateness watermark"
                ))

                print(
                    f"LATE EVENT: {sensor_id} | "
                    f"Event time: {event_time}"
                )

                return "late"

        # Accepted event: update the five-minute aggregate.
        update_aggregate(cursor, event, event_time)

        # Update the sensor's maximum event time.
        if (
            previous_max is None
            or event_time > previous_max
        ):
            max_event_times[sensor_id] = event_time

        # Advance watermark and finalize completed windows.
        current_max = max_event_times[sensor_id]

        watermark = current_max - timedelta(
            minutes=ALLOWED_LATENESS_MINUTES
        )

        finalize_windows(cursor, sensor_id, watermark)

        # Evaluate the sustained-temperature alert.
        check_sustained_temperature(
            cursor,
            sensor_id,
            event_time,
            temperature
        )

    return "processed"


def main():
    connection = get_connection()

    ensure_processor_columns(connection)

    max_event_times = load_max_event_times(connection)

    consumer.subscribe([TOPIC])

    print("=" * 55)
    print("SAVANNA FRESH STREAM PROCESSOR STARTED")
    print(f"Kafka topic: {TOPIC}")
    print(f"Temperature threshold: {THRESHOLD} C")
    print(f"Window duration: {WINDOW_MINUTES} minutes")
    print(
        f"Allowed lateness: "
        f"{ALLOWED_LATENESS_MINUTES} minutes"
    )
    print("Database: PostgreSQL")
    print("=" * 55)

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                print("Kafka error:", msg.error())
                continue

            try:
                event = json.loads(
                    msg.value().decode("utf-8")
                )

                result = process_event(
                    connection,
                    event,
                    max_event_times
                )

                # Commit the database transaction first.
                connection.commit()

                # Only then acknowledge the Kafka message.
                consumer.commit(
                    message=msg,
                    asynchronous=False
                )

                if result == "processed":
                    print(
                        f"PROCESSED: {event['sensor_id']} | "
                        f"{event['temperature']} C | "
                        f"{event['event_time']}"
                    )

            except Exception as error:
                connection.rollback()

                print("PROCESSING ERROR:", error)
                print(
                    "Stopping so the uncommitted message "
                    "can be replayed after restart."
                )

                raise

    except KeyboardInterrupt:
        print("\nStopping stream processor...")

    finally:
        consumer.close()
        connection.close()
        print("Stream processor stopped.")


if __name__ == "__main__":
    main()
