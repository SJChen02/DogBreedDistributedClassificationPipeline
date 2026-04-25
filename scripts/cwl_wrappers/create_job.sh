#!/bin/bash
# Run create_job.py from the host virtual environment.
# This script creates one workflow_runs row and prints the new job_id.
set -euo pipefail

exec /opt/eda2cw-venv/bin/python /opt/eda2cw/scripts/create_job.py "$@"
