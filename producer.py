"""
Fleet Telemetry Producer
-------------------------
Simulates N delivery trucks, each emitting a telemetry event roughly once
per second: GPS position, speed, temperature, fuel level, and status.

Each message is keyed by truck_id. In a multi-partition topic this keeps
every truck's events on the same partition, preserving per-truck ordering
(a real production concern, not just a demo detail).

Usage:
    python producer.py
"""

import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "fleet-events"
NUM_TRUCKS = 10
TICK_SECONDS = 1.0

# Starting region: roughly the Bay Area, so positions stay in a believable cluster
CENTER_LAT, CENTER_LON = 37.6, -122.1

STATUSES = ["moving", "idle", "stopped"]


class Truck:
    """Holds mutable simulated state for a single truck."""

    def __init__(self, truck_id: str):
        self.truck_id = truck_id
        self.lat = CENTER_LAT + random.uniform(-0.3, 0.3)
        self.lon = CENTER_LON + random.uniform(-0.3, 0.3)
        self.speed = random.uniform(0, 65)
        self.temperature = random.uniform(33, 39)  # reefer trucks, target ~34-38F
        self.fuel_level = random.uniform(40, 100)
        self.status = random.choice(STATUSES)

    def tick(self):
        """Advance this truck's state by one simulated time step."""
        # Occasionally flip status
        if random.random() < 0.05:
            self.status = random.choice(STATUSES)

        if self.status == "moving":
            self.speed = max(0, min(70, self.speed + random.uniform(-5, 5)))
            # Move roughly proportional to speed
            self.lat += random.uniform(-1, 1) * self.speed * 0.00001
            self.lon += random.uniform(-1, 1) * self.speed * 0.00001
        else:
            self.speed = max(0, self.speed - random.uniform(0, 10))

        # Temperature drifts slowly, with rare excursions to create alert-worthy events
        drift = random.uniform(-0.3, 0.3)
        if random.random() < 0.02:
            drift += random.choice([-3, 3])  # simulate a cooling fault
        self.temperature += drift

        self.fuel_level = max(0, self.fuel_level - random.uniform(0, 0.05))

    def to_event(self) -> dict:
        return {
            "truck_id": self.truck_id,
            "event_time": datetime.now(timezone.utc).isoformat(),
            "lat": round(self.lat, 5),
            "lon": round(self.lon, 5),
            "speed_mph": round(self.speed, 1),
            "temperature_f": round(self.temperature, 1),
            "fuel_level_pct": round(self.fuel_level, 1),
            "status": self.status,
        }


def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )

    trucks = [Truck(f"truck-{i:03d}") for i in range(NUM_TRUCKS)]

    print(f"Producing events for {NUM_TRUCKS} trucks to topic '{TOPIC}'. Ctrl+C to stop.")

    try:
        while True:
            for truck in trucks:
                truck.tick()
                event = truck.to_event()
                producer.send(TOPIC, key=truck.truck_id, value=event)
                print(f"sent: {event}")
            producer.flush()
            time.sleep(TICK_SECONDS)
    except KeyboardInterrupt:
        print("\nStopping producer.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
