#!/bin/bash
# Run the Spark inference step for one job.
# This sets the Python environments Spark should use, runs spark-submit,
# then prints the job_id again for the next CWL step.
# Args:
#   $1  file containing the job_id
#   $2  dataset root path
#   $3  model name
#   $4  optional Spark master URL
set -euo pipefail

JOB_ID_FILE="$1"
DATASET_ROOT="$2"
MODEL_NAME="$3"
SPARK_MASTER="${4:-spark://10.134.12.33:7077}"

JOB_ID=$(cat "$JOB_ID_FILE")

export PYSPARK_DRIVER_PYTHON=/opt/eda2cw-venv/bin/python
export PYSPARK_PYTHON=/opt/pytorch-venv/bin/python

# Keep Spark logs off this wrapper's stdout.
/opt/spark/bin/spark-submit \
    --master "$SPARK_MASTER" \
    /opt/eda2cw/scripts/inference.py \
    --job-id "$JOB_ID" \
    --dataset-root "$DATASET_ROOT" \
    --model-name "$MODEL_NAME" \
    1>&2

echo "$JOB_ID"
