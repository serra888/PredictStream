import csv
import json
import time
from pathlib import Path
from datetime import datetime, timezone
from confluent_kafka import Producer

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_PATH = BASE_DIR / "data" / "stream.csv"

TOPIC = "machine-sensors"

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "client.id": "predictstream-producer",
    "enable.idempotence": True,
    "acks": "all"
})


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Delivered | Partition: {msg.partition()} "
            f"| Offset: {msg.offset()}"
        )


def stream_data():

    with open(DATA_PATH, newline="", encoding="utf-8") as file:

        reader = csv.DictReader(file)

        for row in reader:

            event = {
                "udi": int(row["UDI"]),
                "product_id": row["Product ID"],
                "type": row["Type"],
                "air_temperature": float(row["Air temperature [K]"]),
                "process_temperature": float(row["Process temperature [K]"]),
                "rotational_speed": int(row["Rotational speed [rpm]"]),
                "torque": float(row["Torque [Nm]"]),
                "tool_wear": int(row["Tool wear [min]"]),
                "actual_failure": int(row["Machine failure"]),
                "event_time": datetime.now(timezone.utc).isoformat()
            }

            producer.produce(
                TOPIC,
                key=event["product_id"],
                value=json.dumps(event).encode("utf-8"),
                callback=delivery_report
            )

            producer.poll(0)

            print(f"Sending record: {event['udi']}")

            time.sleep(1)


if __name__ == "__main__":

    print("PredictStream Producer started.")

    try:
        stream_data()

    except KeyboardInterrupt:
        print("\nProducer stopped by user.")

    finally:
        remaining = producer.flush(10)
        print(f"Undelivered messages: {remaining}")
        print("Producer finished.")
