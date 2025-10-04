import time
import random
import orjson as json
from confluent_kafka import Producer


def main() -> None:
    producer = Producer({"bootstrap.servers": "localhost:19092"})
    lines = ["M1", "M4", "T3a", "Bus38", "RERB"]

    while True:
        record = {
            "event_ts": int(time.time() * 1000),
            "line": random.choice(lines),
            "vehicle_id": f"veh-{random.randint(1, 200)}",
            "lat": 48.85 + random.random() / 100,
            "lon": 2.34 + random.random() / 100,
            "delay_sec": max(0, int(random.gauss(120, 90))),
        }
        producer.produce("idfm.raw", json.dumps(record))
        producer.flush()
        time.sleep(0.5)


if __name__ == "__main__":
    main()


