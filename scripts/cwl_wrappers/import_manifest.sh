#!/bin/bash
# CWL wrapper for import_manifest.py.
#
# Loads the per-image manifest CSV into job_manifest and passes the job_id
# through to stdout so the next CWL step can consume it as a File input.
# The pass-through is how we chain ordering dependencies in CWL without
# JavaScript: each step takes a job_id File and emits a job_id File, so
# the DAG edges are explicit and typed.
#
# Positional args:
#   $1  job_id_file   — File containing the integer job_id
#   $2  manifest_csv  — File produced by prepare_manifest (the CSV)
set -euo pipefail

JOB_ID_FILE="$1"
CSV_FILE="$2"

JOB_ID=$(cat "$JOB_ID_FILE")

# import_manifest.py's own stdout/stderr is human log output; we don't want
# it mixing with the job_id we emit at the end. Redirect its output to
# stderr so only the job_id ends up on our stdout.
/opt/eda2cw-venv/bin/python /opt/eda2cw/scripts/import_manifest.py \
    --job-id "$JOB_ID" \
    --csv "$CSV_FILE" \
    1>&2

echo "$JOB_ID"
