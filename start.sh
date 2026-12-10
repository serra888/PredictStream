#!/bin/bash

set -e

cd "$(dirname "$0")"

echo "Starting PredictStream infrastructure..."

docker compose up -d

echo "Waiting for PostgreSQL..."

until docker exec predictstream-postgres \
    pg_isready -U spark -d predictstream > /dev/null 2>&1
do
    sleep 2
done

docker exec -i predictstream-postgres \
    psql -v ON_ERROR_STOP=1 -U spark -d predictstream \
    < config/init.sql

echo "Waiting for Kafka..."

until docker exec predictstream-kafka \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --list > /dev/null 2>&1
do
    sleep 2
done

docker exec predictstream-kafka \
    /opt/kafka/bin/kafka-topics.sh \
    --create \
    --if-not-exists \
    --topic machine-sensors \
    --bootstrap-server localhost:9092 \
    --partitions 3 \
    --replication-factor 1

echo "Infrastructure ready."

docker compose ps

echo "Grafana: http://localhost:3000"
