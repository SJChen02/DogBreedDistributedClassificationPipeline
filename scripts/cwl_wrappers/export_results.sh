#!/bin/bash
# CWL wrapper for export_results.py.
#
# Writes the canonical export into the persistent CWL outdir on host, then
# copies it into the current working directory so the outer CWL tool can
# still discover it via a simple glob binding.
#
# Positional args:
#   $1  job_id_file   - File containing the integer job_id
#   $2  format        - "csv" or "jsonl" (default: csv)
#
# Emits the output file's basename on stdout for debuggability. cwltool
# ignores it; the File output is discovered via the glob binding.
set -euo pipefail

JOB_ID_FILE="$1"
FORMAT="${2:-csv}"

JOB_ID=$(cat "$JOB_ID_FILE")
OUT_BASENAME="results-${JOB_ID}.${FORMAT}"
EXPORT_DIR="/opt/eda2cw/cwl/outputs"
OUT_FILE="${EXPORT_DIR}/${OUT_BASENAME}"

# Redirect export_results.py's own logging (including the absolute output
# path it prints on stdout) to stderr so this wrapper's stdout stays clean.
/opt/eda2cw-venv/bin/python /opt/eda2cw/scripts/export_results.py \
    --job-id "$JOB_ID" \
    --output "$OUT_FILE" \
    --format "$FORMAT" \
    1>&2

# Keep a copy in the CWL step working directory so outputBinding.glob can
# still pick it up, while the DB points at the persistent host path above.
cp -f "$OUT_FILE" "./$OUT_BASENAME"

echo "$OUT_BASENAME"
