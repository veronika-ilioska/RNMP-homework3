import argparse
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd
from kafka import KafkaProducer

from diabetes_schema import FEATURES, HEALTH_DATA, HEALTH_LABELS, RECORD_ID, TARGET


def produce(path: Path, bootstrap_servers: str, limit: int | None, interval: float) -> int:
    df = pd.read_csv(path, nrows=limit)
    columns = [RECORD_ID, TARGET, *FEATURES]
    missing = set(columns).difference(df.columns)
    if missing:
        raise ValueError(f"Missing CSV columns: {', '.join(sorted(missing))}. Run split_diabetes.py first.")
    if df.empty:
        return 0

    df = df[columns].astype(dict.fromkeys([TARGET, *FEATURES], float))

    labels = df[TARGET]
    feature_rows = df.drop(columns=[TARGET])
    json_lines = feature_rows.to_json(orient="records", lines=True, double_precision=15).splitlines()

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        enable_idempotence=True,
        acks="all",
        linger_ms=10,
        value_serializer=lambda value: json.dumps(
            value, allow_nan=False, separators=(",", ":")
        ).encode("utf-8"),
    )
    pending = []
    try:
        for line, label in zip(json_lines, labels, strict=True):
            record = json.loads(line)
            record_id = record[RECORD_ID]
            key = str(record_id).encode("utf-8")
            pending.append(producer.send(HEALTH_DATA, key=key, value=record))
            pending.append(producer.send(
                HEALTH_LABELS, key=key, value={RECORD_ID: record_id, "label": int(label)}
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
    parser = argparse.ArgumentParser(description="Send the online diabetes CSV to Kafka one JSON record at a time.")
    parser.add_argument("--input", type=Path, default=Path(__file__).resolve().with_name("online.csv"))
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--limit", type=int, help="Number of rows to replay. Defaults to the entire CSV.")
    parser.add_argument("--interval", type=float, default=0, help="Seconds to wait between rows.")
    args = parser.parse_args()

    sent = produce(args.input, args.bootstrap_servers, args.limit, args.interval)
    print(f"Kafka acknowledged {sent:,} records in each of {HEALTH_DATA} and {HEALTH_LABELS}.")


if __name__ == "__main__":
    main()
