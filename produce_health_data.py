import json
import os
import time
import pandas as pd
from kafka import KafkaProducer

df = pd.read_csv("data/online.csv")

producer = KafkaProducer(
    bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    value_serializer=lambda record: json.dumps(record).encode("utf-8")
)

for line in df.to_json(orient="records", lines=True).splitlines():

    record = json.loads(line)

    record_id = record["record_id"]
    label = record.pop("Diabetes_binary")

    key = str(record_id).encode("utf-8")

    producer.send("health_data", key=key, value=record)

    producer.send(
        "health_data_labels",
        key=key,
        value={"record_id": record_id, "label": int(label)}
    )

    time.sleep(0.1)

producer.flush()
producer.close()

print("Sent records:", len(df))