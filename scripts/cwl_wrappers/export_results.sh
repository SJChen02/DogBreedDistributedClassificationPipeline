#!/bin/bash
# Run export_results.py and place the output in the main CWL outputs folder.
# Then copy that file into the current step folder so CWL can return it.
# Args:
#   $1  file containing the job_id
#   $2  export format: csv or jsonl (default: csv)
set -euo pipefail

JOB_ID_FILE="$1"
FORMAT="${2:-csv}"

JOB_ID=$(cat "$JOB_ID_FILE")
OUT_BASENAME="results-${JOB_ID}.${FORMAT}"
EXPORT_DIR="/opt/eda2cw/cwl/outputs"
OUT_FILE="${EXPORT_DIR}/${OUT_BASENAME}"

# Keep the Python script's own output off this wrapper's stdout.
/opt/eda2cw-venv/bin/python /opt/eda2cw/scripts/export_results.py \
    --job-id "$JOB_ID" \
    --output "$OUT_FILE" \
    --format "$FORMAT" \
    1>&2

# Put a copy in the current step folder so CWL can pick it up as an output file.
cp -f "$OUT_FILE" "./$OUT_BASENAME"

echo "$OUT_BASENAME"
