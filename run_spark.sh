#!/bin/bash

set -e

cd "$(dirname "$0")"
set -a
source .env
set +a
if [ "$CONDA_DEFAULT_ENV" != "predictstream" ]; then
    echo "Activate the predictstream Conda environment first."
    exit 1
fi

export JAVA_HOME="$CONDA_PREFIX"
export PATH="$JAVA_HOME/bin:$PATH"

echo "Starting PredictStream Spark Consumer..."

spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.4 \
    spark/stream_prediction.py
