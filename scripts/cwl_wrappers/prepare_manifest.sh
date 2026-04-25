#!/bin/bash
# Run prepare_manifest.py on worker-01 over SSH.
# The CSV is written to stdout on the worker and streamed back to this CWL step.
# Args:
#   $1  file containing the job_id
#   $2  dataset root path on worker-01
#   optional flags:
#     --worker-ip IP
#     --limit N
set -euo pipefail

JOB_ID_FILE="$1"
DATASET_ROOT="$2"
shift 2

WORKER_IP="10.134.12.83"
LIMIT_FLAGS=()

while [[ $# -gt 0 ]]; do
    case "$1" in
        --worker-ip)
            WORKER_IP="$2"
            shift 2
            ;;
        --limit)
            LIMIT_FLAGS=(--limit "$2")
            shift 2
            ;;
        *)
            echo "prepare_manifest.sh: unknown argument: $1" >&2
            exit 2
            ;;
    esac
done

JOB_ID=$(cat "$JOB_ID_FILE")
SSH_KEY="/home/almalinux/.ssh/eda2cw_host_to_workers"

# Build the remote Python command, adding --limit only when it was provided.
REMOTE_CMD=(
    /usr/bin/python3
    /opt/eda2cw/scripts/prepare_manifest.py
    --job-id "$JOB_ID"
    --dataset-root "$DATASET_ROOT"
    --out /dev/stdout
    "${LIMIT_FLAGS[@]}"
)

exec ssh \
    -i "$SSH_KEY" \
    -o BatchMode=yes \
    -o StrictHostKeyChecking=yes \
    -o ConnectTimeout=10 \
    "almalinux@${WORKER_IP}" \
    "${REMOTE_CMD[*]}"
