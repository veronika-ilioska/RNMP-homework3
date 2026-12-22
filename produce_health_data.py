import argparse
import json
import time
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer


def produce(path: Path, bootstrap_servers: str, limit: int | None, interval: float) -> int:
    df = pd.read_csv(path, nrows=limit)
    if df.empty:
        return 0

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        enable_idempotence=True,
        acks="all",
        linger_ms=10,
        value_serializer=lambda record: json.dumps(record, allow_nan=False).encode("utf-8"),
    )
    pending = []
    try:
        for line in df.to_json(orient="records", lines=True, double_precision=15).splitlines():
            record = json.loads(line)
            record_id = record["record_id"]
            label = record.pop("Diabetes_binary")
            if type(record_id) is not int or record_id < 1 or label not in (0, 1):
                raise ValueError(f"Invalid record_id or label for record {record_id!r}")

            key = str(record_id).encode("utf-8")
            pending.append(producer.send("health_data", key=key, value=record))
            pending.append(producer.send(
                "health_data_labels", key=key, value={"record_id": record_id, "label": int(label)}
            ))
            if len(pending) >= 1024:
                for delivery in pending:
                    delivery.get(timeout=30)
                pending.clear()
            if interval:
                time.sleep(interval)
        for delivery in pending:
            delivery.get(timeout=30)
    finally:
        producer.close(timeout=30)
    return len(df)


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream online.csv to Kafka as JSON records.")
    default_input = Path(__file__).resolve().parent / "data" / "online.csv"
    parser.add_argument("--input", type=Path, default=default_input)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--limit", type=int, help="Maximum number of records to send.")
    parser.add_argument("--interval", type=float, default=0, help="Pause in seconds between records.")
    args = parser.parse_args()


    sent = produce(args.input, args.bootstrap_servers, args.limit, args.interval)
    print(f"Kafka acknowledged {sent:,} records in each of health_data and health_data_labels.")


if __name__ == "__main__":
    main()
