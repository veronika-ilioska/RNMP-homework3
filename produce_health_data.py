import json
import time
import pandas as pd
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda x: json.dumps(x).encode("utf-8")
)

df = pd.read_csv("data/online.csv")

for line in df.to_json(orient="records", lines=True).splitlines():

    record = json.loads(line)

    record_id = record["record_id"]
    label = record.pop("Diabetes_binary")

    key = str(record_id).encode("utf-8")

    producer.send(
        "health_data",
        key=key,
        value=record
    )

    producer.send(
        "health_data_labels",
        key=key,
        value={"record_id": record_id, "label": int(label)}
    )

    print("Sent record:", record_id)

    time.sleep(1)

producer.flush()
producer.close()