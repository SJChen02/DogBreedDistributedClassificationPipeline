#!/bin/bash
# Run import_manifest.py to load the manifest CSV into Postgres.
# Then print the same job_id again so the next CWL step can keep using it.
# Args:
#   $1  file containing the job_id
#   $2  manifest CSV produced by prepare_manifest
set -euo pipefail

JOB_ID_FILE="$1"
CSV_FILE="$2"

JOB_ID=$(cat "$JOB_ID_FILE")

# Keep the Python script's log output off this wrapper's stdout.
/opt/eda2cw-venv/bin/python /opt/eda2cw/scripts/import_manifest.py \
    --job-id "$JOB_ID" \
    --csv "$CSV_FILE" \
    1>&2

echo "$JOB_ID"
