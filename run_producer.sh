#!/bin/bash

set -e

cd "$(dirname "$0")"

if [ "$CONDA_DEFAULT_ENV" != "predictstream" ]; then
    echo "Activate the predictstream Conda environment first."
    exit 1
fi

echo "Starting PredictStream Producer..."

python producer/producer.py
