#!/bin/bash
# CWL wrapper for the Spark inference step.
#
# Responsibilities that belong in shell, not CWL YAML:
#   - Set PYSPARK_DRIVER_PYTHON and PYSPARK_PYTHON to the two disjoint venvs.
#   - Build the spark-submit command line.
#
# Positional args:
#   $1  job_id_file   - File containing the integer job_id
#   $2  dataset_root  - Absolute path on every worker
#   $3  model_name    - Supported torchvision model registry key
#   $4  spark_master  - Optional; defaults to the fixed infra URL
#
# Emits the job_id on stdout so downstream CWL steps can chain on File
# dependency.
set -euo pipefail

JOB_ID_FILE="$1"
DATASET_ROOT="$2"
MODEL_NAME="$3"
SPARK_MASTER="${4:-spark://10.134.12.33:7077}"

JOB_ID=$(cat "$JOB_ID_FILE")

export PYSPARK_DRIVER_PYTHON=/opt/eda2cw-venv/bin/python
export PYSPARK_PYTHON=/opt/pytorch-venv/bin/python

# spark-submit is noisy. Redirect everything to stderr so stdout stays clean
# for the job_id pass-through.
/opt/spark/bin/spark-submit \
    --master "$SPARK_MASTER" \
    /opt/eda2cw/scripts/inference.py \
    --job-id "$JOB_ID" \
    --dataset-root "$DATASET_ROOT" \
    --model-name "$MODEL_NAME" \
    1>&2

echo "$JOB_ID"
