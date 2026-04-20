#!/bin/bash
# CWL wrapper for prepare_manifest.py.
#
# prepare_manifest.py runs on worker-01 (that's where the 313k-image dataset
# lives on /opt/datasets/...). cwltool runs on host. This script bridges the
# hop: ssh to worker-01, invoke the python script with --out /dev/stdout so
# the CSV streams straight back through the ssh channel, and let the outer
# CWL tool capture that as its stdout File.
#
# See viva_design_notes §22 for why this is a shell script and not inlined
# in the .cwl file. See §25 for why this wrapper supports --limit and uses
# a mix of positional + prefixed args.
#
# Argument shape:
#   $1  job_id_file   (positional, required)  — File with the integer job_id
#   $2  dataset_root  (positional, required)  — Abs path on worker-01
#   then any of, in any order:
#     --worker-ip IP    — override worker-01's IP (default 10.134.12.83)
#     --limit N         — forward to prepare_manifest.py for smoke testing
#
# The mix of positional-for-required and --flag-for-optional is deliberate:
# CWL's position bindings emit args in VALUE order, so if an optional
# positional is omitted the next positional shifts up. Using named flags
# for optionals avoids that whole class of bug.
#
# SSH auth: uses /home/almalinux/.ssh/eda2cw_host_to_workers (07-host-keys.yml).
# BatchMode=yes + StrictHostKeyChecking=yes — fail loud, never prompt.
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

# Build the remote python command once so --limit is cleanly optional.
# Quoting: LIMIT_FLAGS expanded inside double quotes to preserve arg splitting
# on the local side; the whole string is passed as ONE argument to ssh, which
# hands it to the remote shell — so further quoting there isn't needed (our
# inputs are trusted numeric / path values).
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
