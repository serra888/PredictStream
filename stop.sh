#!/bin/bash

set -e

cd "$(dirname "$0")"

echo "Stopping PredictStream infrastructure..."

docker compose stop

echo "Infrastructure stopped."
echo "Stored data and dashboards are preserved."
