# Fleet Telemetry Pipeline: Kafka → DuckDB → Streamlit

A real-time pipeline simulating 10 delivery trucks streaming telemetry
(GPS, speed, temperature, fuel) through Kafka, landed into DuckDB via a
micro-batching consumer, and visualized on an auto-refreshing dashboard.

## Architecture

```
producer.py  --(Kafka topic: fleet-events)-->  consumer.py  -->  fleet_data.duckdb  -->  dashboard.py
```

## Prerequisites

- Kafka 4.3.1 running locally (broker on `localhost:9092`), same setup as
  your existing `D:\kafka\kafka_2.13-4.3.1` install.
- Python environment with `pip install -r requirements.txt`

## Setup

**1. Start Kafka** (in its own window, if not already running):

```powershell
cd D:\kafka\kafka_2.13-4.3.1
$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17.0.19.10-hotspot"
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

**2. Create the topic** (one-time; skip if it already exists):

```powershell
.\bin\windows\kafka-topics.bat --create --topic fleet-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

Note: this project uses **3 partitions** (unlike the single-partition
`test-topic` from earlier) so you can see partition-key routing in
action — every truck's events land consistently on the same partition
because messages are keyed by `truck_id`.

**3. Install Python dependencies:**

```powershell
cd fleet_pipeline
pip install -r requirements.txt
```

**4. Run each component in its own terminal window, in this order:**

```powershell
# Window A: producer
python producer.py

# Window B: consumer
python consumer.py

# Window C: dashboard
streamlit run dashboard.py
```

The dashboard opens in your browser and refreshes every few seconds.

## What to look at / demonstrate

- **`producer.py`** — keys messages by `truck_id`, so ordering per-truck
  is preserved even across multiple partitions.
- **`consumer.py`** — micro-batches inserts (by count or time, whichever
  triggers first) instead of writing row-by-row, and computes a
  `temperature_alert` flag at write time.
- **`dashboard.py`** — queries the DuckDB file read-only on each refresh,
  since only one process can hold a DuckDB file open for writing at a time.

## Extending this later

- Swap the simulated producer for a real data source (an API poll loop,
  a file-tailer, etc.) — the Kafka/consumer/dashboard layers don't change.
- Add a `dbt` project on top of `fleet_data.duckdb` for staging/marts,
  matching the pattern used in the FMCSA and WOTC projects.
- Increase partitions and run multiple consumer instances in the same
  `group_id` to see Kafka's consumer-group load balancing in action.
