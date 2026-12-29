Savanna Fresh – Real-Time IoT Cold-Chain Monitoring System







Project Overview

Savanna Fresh is a real-time Internet of Things (IoT) cold-chain monitoring system designed to monitor temperature conditions during the storage and transportation of perishable agricultural products.

The system simulates temperature sensors and continuously streams temperature readings through Redpanda, a Kafka-compatible event streaming platform. A Python stream-processing application consumes incoming events, performs event-time processing, calculates temperature aggregates, identifies late-arriving events and detects sustained temperature breaches.

Sensor readings and alerts are stored in PostgreSQL and displayed through an interactive Streamlit dashboard. When a sensor remains above the configured temperature threshold of 8°C for approximately five minutes, the system generates a console alert and attempts an SMS notification through the Africa's Talking Sandbox.

Project Objectives





Develop a real-time IoT temperature monitoring pipeline.



Simulate multiple temperature sensors generating continuous JSON events.



Stream sensor data using Redpanda and Kafka-compatible messaging.



Implement event-time processing and five-minute tumbling windows.



Handle out-of-order and late-arriving events.



Store sensor readings and aggregates in PostgreSQL.



Build an interactive Streamlit monitoring dashboard.



Detect sustained temperature breaches above 8°C.



Integrate SMS notifications using Africa's Talking Sandbox.



Measure event-processing latency using p50 and p95.



Demonstrate consumer recovery and offset management.



System Architecture

flowchart TD
    A["IoT Temperature Sensors"] --> B["Python Sensor Simulator"]
    B --> C["Redpanda / Kafka Topic"]
    C --> D["Python Stream Processor"]
    D --> E["Event-Time Processing"]
    E --> F["Five-Minute Tumbling Windows"]
    E --> G["Late Event Detection"]
    F --> H[("PostgreSQL Database")]
    G --> H
    H --> I["Streamlit Dashboard"]
    D --> J["Temperature Breach Detection"]
    J --> K["Console Notification"]
    J --> L["Africa's Talking SMS Sandbox"]



Data Flow





The Python sensor simulator generates temperature readings for five simulated sensors.



Events are serialized into JSON messages and published to Redpanda.



The stream processor consumes messages from the temperature-events topic.



Events are processed using event timestamps and five-minute tumbling windows.



Late-arriving events are identified and recorded separately.



Accepted readings and aggregates are stored in PostgreSQL.



The Streamlit dashboard retrieves and visualizes monitoring information.



Sustained temperature breaches trigger console and SMS notification attempts.



Technologies Used







Technology



Purpose





Python



Sensor simulation and stream processing





Redpanda



Real-time event streaming





Kafka protocol



Producer-consumer communication





PostgreSQL



Persistent data storage





Streamlit



Interactive dashboard





Plotly



Data visualization





Pandas



Data analysis





Africa's Talking



SMS notification integration





Docker



Infrastructure management





Python-dotenv



Environment configuration





Pytest



Testing support



Project Structure

savanna-fresh-iot/
│
├── producer/
│   └── sensor_simulator.py
│
├── consumer/
│   └── stream_processor.py
│
├── database/
│   ├── schema.sql
│   ├── db.py
│   └── __init__.py
│
├── dashboard/
│   └── app.py
│
├── notifications/
│   ├── alert_notifier.py
│   └── __init__.py
│
├── tests/
│
├── deliverables/
│
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md



Sensor Simulation

The system simulates five temperature sensors:





SENSOR-001



SENSOR-002



SENSOR-003



SENSOR-004



SENSOR-005

The producer continuously generates temperature readings containing:





Unique event ID



Sensor ID



Event timestamp



Emission timestamp



Temperature value



Late-event test indicator

Selected events are deliberately backdated to simulate out-of-order and late-arriving data.

A controlled temperature-breach test mode can be enabled for SENSOR-005 to generate readings above the configured 8°C threshold.

Real-Time Stream Processing

The Python consumer processes incoming sensor events using event-time semantics.

Window Aggregation

The system uses five-minute tumbling windows to calculate:





Average temperature



Minimum temperature



Maximum temperature



Number of readings



Watermark and Late-Event Handling

A two-minute allowed-lateness configuration is used to manage out-of-order events.

Events arriving behind the applicable watermark are identified and recorded in the late_events database table rather than included in the normal aggregation path.

Data Integrity

Unique event IDs and database conflict handling help prevent duplicate records during message processing and consumer recovery.

Database Design

PostgreSQL stores sensor readings, aggregated results, alerts and late-arriving events.







Table



Description





sensor_events



Individual sensor readings





temperature_aggregates



Window-based temperature statistics





temperature_alerts



Generated temperature alerts





late_events



Late-arriving sensor events



Temperature Alert System

The system uses a configurable temperature threshold of 8°C.

An alert is generated when a sensor remains above the threshold for approximately five minutes, subject to sustained-breach validation.

The detection process considers:





Number of valid temperature readings.



Duration covered by the readings.



Whether readings remain above the threshold.



Gaps between consecutive readings.



Whether an unresolved alert already exists.

Deliberately backdated test events are excluded from sustained-breach validation.

When a qualifying breach is detected:





An alert is saved in PostgreSQL.



A detailed notification is printed to the console.



The application attempts to send an SMS through Africa's Talking.



Console notification remains available if SMS is unavailable.

The Africa's Talking integration uses the Sandbox environment for testing.

Interactive Monitoring Dashboard

The Streamlit dashboard provides an interactive interface for monitoring the cold-chain environment.

Dashboard features include:





Number of reporting sensors.



Latest temperature readings.



Active temperature alerts.



Total late-arriving events.



Individual sensor temperature status.



Temperature aggregates and visualizations.



Event-processing latency statistics.



Alert records.



Data freshness timestamp.

The dashboard automatically refreshes to display updated monitoring information.

Dashboard URL: http://localhost:8501

Performance Measurement

The system measures event-to-database-ingestion latency using the difference between the event timestamp and the database receipt timestamp.

Performance statistics include:





p50 latency: Median event-to-database-ingestion latency.



p95 latency: Latency below which 95% of measured events fall.



Measured events: Number of events included in the calculation.

These measurements indicate how quickly sensor events move through the processing pipeline into persistent storage.

Note: The current latency measurement represents event-to-database-ingestion time, not complete browser dashboard rendering time.

Consumer Recovery and Reliability

The project demonstrates consumer recovery using Kafka consumer-group offset management.

During the recovery test:





The producer continued generating sensor events.



The stream-processing consumer was stopped.



New messages accumulated in the Redpanda topic.



The consumer was restarted using the same consumer group.



Processing resumed from the committed offset.



The accumulated backlog was processed.

Consumer lag increased during the interruption and returned to zero after recovery.

Unique event IDs and database conflict handling support duplicate prevention during processing.

Installation and Setup



Prerequisites





Python 3.10 or later



Docker Desktop



Visual Studio Code or another Python IDE



1. Extract or Clone the Project

Navigate to the project directory:

cd C:\Users\User\Desktop\savanna-fresh-iot



2. Create a Virtual Environment

python -m venv venv

Activate the environment:

.\venv\Scripts\Activate.ps1

If PowerShell blocks activation:

Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass

Then activate the environment again.

3. Install Dependencies

python -m pip install -r requirements.txt



4. Configure Environment Variables

Create a .env file in the project root using .env.example as a template.

Example configuration:

KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=temperature-events
KAFKA_GROUP_ID=savanna-temperature-consumer

DB_HOST=127.0.0.1
DB_PORT=5433
DB_NAME=savanna_iot
DB_USER=savanna_user
DB_PASSWORD=your_database_password

TEMPERATURE_THRESHOLD=8.0
WINDOW_MINUTES=5

BREACH_TEST_MODE=true
BREACH_SENSOR_ID=SENSOR-005
BREACH_TEMPERATURE_MIN=9.0
BREACH_TEMPERATURE_MAX=10.5

AT_USERNAME=sandbox
AT_API_KEY=your_africas_talking_sandbox_api_key
AT_RECIPIENT=your_registered_sandbox_test_number
AT_SMS_ENABLED=true

Replace the example values with your local configuration.

Security: Never commit your actual .env file, database password or Africa's Talking API key to GitHub.

5. Start Docker Infrastructure

Ensure Docker Desktop is running.

Start the Redpanda and PostgreSQL containers:

docker start savanna-redpanda
docker start savanna-postgres

Verify:

docker ps



6. Verify the Redpanda Topic

docker exec savanna-redpanda rpk topic list

The application uses:

temperature-events

Create the topic if it does not exist:

docker exec savanna-redpanda rpk topic create temperature-events



7. Initialize the Database

If the database schema has not already been applied:

docker exec -i savanna-postgres psql -U savanna_user -d savanna_iot < database/schema.sql



Running the Application

Run the producer, consumer and dashboard in three separate PowerShell terminals.

Terminal 1: Start the Producer

python producer/sensor_simulator.py



Terminal 2: Start the Stream Processor

python consumer/stream_processor.py



Terminal 3: Start the Dashboard

streamlit run dashboard/app.py

Open the dashboard:

http://localhost:8501

Verification Commands



Check Docker Containers

docker ps



Check Redpanda Topic

docker exec savanna-redpanda rpk topic list



Check Sensor Events

docker exec savanna-postgres psql -U savanna_user -d savanna_iot -c "SELECT COUNT(*) FROM sensor_events;"



Check Temperature Alerts

docker exec savanna-postgres psql -U savanna_user -d savanna_iot -c "SELECT id, sensor_id, temperature, created_at, resolved_at FROM temperature_alerts ORDER BY created_at DESC;"



Check Late Events

docker exec savanna-postgres psql -U savanna_user -d savanna_iot -c "SELECT COUNT(*) FROM late_events;"



Check Temperature Aggregates

docker exec savanna-postgres psql -U savanna_user -d savanna_iot -c "SELECT sensor_id, window_start, average_temperature, min_temperature, max_temperature, event_count FROM temperature_aggregates ORDER BY window_start DESC LIMIT 10;"



Expected Results

When the system is running successfully:





Five simulated sensors generate continuous readings.



Temperature events are published to Redpanda.



The stream processor consumes and processes incoming events.



Five-minute temperature aggregates are stored in PostgreSQL.



Late-arriving events are identified and recorded.



The Streamlit dashboard displays sensor information and system metrics.



Sustained temperature breaches generate database and console alerts.



The Africa's Talking Sandbox integration attempts SMS notification.



Consumer recovery is demonstrated through offset and lag monitoring.



Deliverables

The project deliverables include:





Complete Python source code.



Sensor simulation and stream-processing modules.



PostgreSQL database schema.



Interactive Streamlit dashboard.



SMS notification integration.



System architecture diagram.



Performance and latency measurements.



Alert demonstration evidence.



Consumer recovery demonstration.



Operational documentation.



Conclusion

The Savanna Fresh Cold-Chain Monitoring System demonstrates the application of real-time data engineering and business intelligence technologies in monitoring temperature-sensitive agricultural products.

By integrating IoT sensor simulation, event streaming, event-time processing, PostgreSQL storage, interactive visualization and automated alerting, the project provides an integrated solution for monitoring cold-chain conditions and identifying potential temperature problems.

The implementation also demonstrates late-event handling, performance measurement, data integrity and consumer recovery, highlighting important considerations in developing reliable real-time monitoring systems.



Project: Savanna Fresh – Real-Time IoT Cold-Chain Monitoring System

Course: Advanced Business Intelligence

Practical: Lab 3 – Real-Time IoT Pipeline with Live Dashboard & SMS Alert

Technology Stack: Python, Redpanda, PostgreSQL, Streamlit, Docker and Africa's Talking