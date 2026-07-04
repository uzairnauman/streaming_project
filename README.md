# streaming_project

🚚 Real-Time Fleet Telemetry Streaming System

A production-style streaming data pipeline built using Apache Kafka, DuckDB, and Streamlit to simulate and visualize real-time fleet operations.

This project demonstrates how modern data systems move from event generation → streaming ingestion → batch processing → real-time visualization.

⚙️ Architecture
🚚 Producer (Simulated Trucks)
        ↓
📡 Kafka (fleet-events topic)
        ↓
⚙️ Consumer (Micro-batching + Processing)
        ↓
🗄️ DuckDB (Local analytical store)
        ↓
📄 Parquet Snapshot Layer (atomic updates)
        ↓
📊 Streamlit Dashboard (real-time visualization)
🚀 Key Features
📡 Streaming Pipeline
Kafka-based event ingestion
Keyed messages (truck_id) for partition ordering
Simulated real-time telemetry stream
🚛 Fleet Simulation

Each truck emits:

GPS location
Speed (mph)
Fuel level (%)
Temperature (reefer monitoring)
Operational status
⚙️ Stream Processing
Micro-batched Kafka consumer
Batch-size + time-based flushing
Temperature anomaly detection logic
🗄️ Data Layer
DuckDB for fast local analytics
Parquet snapshot export using atomic writes
Safe updates without partial file reads
📊 Live Dashboard (Streamlit)
Real-time fleet map
Speed trends over time
Temperature monitoring + alerts
Fleet status KPIs
Recent anomaly logs
🧠 What I Learned
Kafka fundamentals and event streaming design
Importance of message keying for ordering guarantees
Micro-batching vs row-by-row ingestion tradeoffs
DuckDB for lightweight analytical workloads
Real-world file concurrency issues on Windows
Why atomic writes (tmp → rename) matter in streaming systems
🧱 Tech Stack
Python
Apache Kafka
DuckDB
Pandas
Streamlit
📁 Project Structure
streaming_project/
│
├── producer.py        # Simulates fleet telemetry events
├── consumer.py        # Kafka consumer + DuckDB + batching logic
├── dashboard.py       # Streamlit real-time dashboard
│
├── fleet_data.duckdb  # Local analytical database
└── fleet_events.parquet  # Snapshot layer for dashboard
▶️ How to Run
1. Start Kafka

Ensure Kafka is running locally:

localhost:9092

Create topic:

fleet-events
2. Run Producer
python producer.py
3. Run Consumer
python consumer.py
4. Run Dashboard
streamlit run dashboard.py

Open:

http://localhost:8501
📊 Output Preview
Live updating fleet map
Real-time KPI metrics
Temperature anomaly detection
Time-series speed & temperature charts
⚠️ Design Decisions
Streamlit reads from Parquet instead of DuckDB to avoid Windows file-locking issues
Atomic file replacement ensures dashboard never reads partial writes
Micro-batching improves ingestion efficiency vs row-by-row inserts
Designed for local simulation and learning, not production scale
🚀 Future Improvements
Replace Parquet layer with SQLite or Kafka Streams
Add multi-consumer scaling
Deploy dashboard (Streamlit Cloud / Docker)
Add alerting system (email/webhooks)
Partitioned Kafka topic scaling simulation
💡 Why this project exists

I built this to understand how real-time data systems actually work:

From:

event generation → streaming ingestion → processing → visualization

Not just theory — but a working end-to-end pipeline.
