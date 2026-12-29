
import json
import random
import time
import uuid
import os

from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer
from dotenv import load_dotenv

# Load environment variables from project root
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(os.path.join(PROJECT_ROOT, ".env"), override=True)

# Kafka / Redpanda configuration
KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092"
    )
}

TOPIC = os.getenv("KAFKA_TOPIC", "temperature-events")

producer = Producer(KAFKA_CONFIG)

# Five simulated cold-storage sensors
SENSORS = [
    "SENSOR-001",
    "SENSOR-002",
    "SENSOR-003",
    "SENSOR-004",
    "SENSOR-005",
]

BASE_TEMPERATURES = {
    "SENSOR-001": 4.0,
    "SENSOR-002": 5.0,
    "SENSOR-003": 3.5,
    "SENSOR-004": 6.0,
    "SENSOR-005": 4.5,
}

# Configuration
EVENT_INTERVAL_SECONDS = 2
LATE_EVENT_INTERVAL = 10
LATE_EVENT_DELAY_MINUTES = 5

# Controlled temperature breach configuration
BREACH_TEST_MODE = os.getenv(
    "BREACH_TEST_MODE",
    "false"
).lower() == "true"

BREACH_SENSOR_ID = os.getenv(
    "BREACH_SENSOR_ID",
    "SENSOR-005"
)

BREACH_TEMPERATURE_MIN = float(
    os.getenv("BREACH_TEMPERATURE_MIN", "9.0")
)

BREACH_TEMPERATURE_MAX = float(
    os.getenv("BREACH_TEMPERATURE_MAX", "10.5")
)

event_counter = 0

def delivery_report(err, msg):
    """Report Kafka message delivery."""

    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Delivered: {msg.key().decode()} | "
            f"Partition: {msg.partition()} | "
            f"Offset: {msg.offset()}"
        )

def generate_temperature(sensor_id):
    """Generate realistic temperatures or controlled breach readings."""

    # Controlled breach for the selected sensor
    if BREACH_TEST_MODE and sensor_id == BREACH_SENSOR_ID:
        return round(
            random.uniform(
                BREACH_TEMPERATURE_MIN,
                BREACH_TEMPERATURE_MAX
            ),
            2
        )

    temperature = BASE_TEMPERATURES[sensor_id]

    # Occasional temperature spike
    if random.random() < 0.15:
        temperature += random.uniform(4.5, 6.0)
    else:
        temperature += random.uniform(-0.8, 0.8)

    return round(temperature, 2)

def generate_event(sensor_id):
    """Generate a timestamped JSON IoT event."""

    global event_counter

    event_counter += 1

    now = datetime.now(timezone.utc)

    # Deliberately generate late events
    is_late = event_counter % LATE_EVENT_INTERVAL == 0

    if is_late:
        event_time = now - timedelta(
            minutes=LATE_EVENT_DELAY_MINUTES
        )
    else:
        event_time = now

    temperature = generate_temperature(sensor_id)

    event = {
        "event_id": str(uuid.uuid4()),
        "event_time": event_time.isoformat(),
        "emitted_at": now.isoformat(),
        "sensor_id": sensor_id,
        "temperature": temperature,
        "is_late_test_event": is_late,
    }

    return event

def main():

    print("=" * 65)
    print("SAVANNA FRESH IOT TEMPERATURE SIMULATOR")
    print("=" * 65)

    print(f"Kafka broker: {KAFKA_CONFIG['bootstrap.servers']}")
    print(f"Topic: {TOPIC}")
    print(f"Active sensors: {len(SENSORS)}")
    print(f"Event interval: {EVENT_INTERVAL_SECONDS} seconds")
    print(f"Late event delay: {LATE_EVENT_DELAY_MINUTES} minutes")

    if BREACH_TEST_MODE:
        print("MODE: CONTROLLED TEMPERATURE BREACH")
        print(f"Breach sensor: {BREACH_SENSOR_ID}")
        print(
            f"Breach temperature: "
            f"{BREACH_TEMPERATURE_MIN}–{BREACH_TEMPERATURE_MAX}°C"
        )
        print("Other sensors remain in normal simulation mode.")
    else:
        print("MODE: NORMAL TEMPERATURE SIMULATION")

    print(f"Late event frequency: Every {LATE_EVENT_INTERVAL} events")
    print("Press CTRL+C to stop.")
    print("=" * 65)

    sensor_index = 0

    try:

        while True:

            sensor_id = SENSORS[
                sensor_index % len(SENSORS)
            ]

            event = generate_event(sensor_id)

            producer.produce(
                topic=TOPIC,
                key=sensor_id,
                value=json.dumps(event),
                callback=delivery_report,
            )

            producer.poll(0)

            print(
                f"Generated: {sensor_id} | "
                f"Temperature: {event['temperature']}°C | "
                f"Event time: {event['event_time']} | "
                f"Late test: {event['is_late_test_event']}"
            )

            if (
                BREACH_TEST_MODE
                and sensor_id == BREACH_SENSOR_ID
            ):
                print("!!! CONTROLLED TEMPERATURE BREACH !!!")

            if event["is_late_test_event"]:
                print("!!! DELIBERATELY BACKDATED EVENT !!!")

            sensor_index += 1

            time.sleep(EVENT_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\nStopping simulator...")

    finally:
        producer.flush()
        print("All pending messages delivered.")
        print("Producer stopped.")

if __name__ == "__main__":
    main()