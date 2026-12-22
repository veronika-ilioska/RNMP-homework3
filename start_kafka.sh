#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
docker compose up -d --wait zookeeper kafka

kafka_topics() {
    MSYS_NO_PATHCONV=1 docker compose exec -T kafka \
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9093 "$@"
}

for topic in health_data health_data_labels health_data_predicted; do
    kafka_topics --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1
done

kafka_topics --create --if-not-exists --topic health_data_accuracy \
    --partitions 1 --replication-factor 1 --config cleanup.policy=compact
