#!/bin/bash
# CWL wrapper for create_job.py.
#
# Why a wrapper: the CWL tool needs stdout to be *only* the bare job_id, and
# create_job.py already honours that contract (job_id on stdout, logs on
# stderr). This wrapper is thin on purpose — it exists so the .cwl file can
# have a stable baseCommand path whose behaviour is documented in one place
# (this script), rather than hard-coding /opt/eda2cw-venv/bin/python paths
# inside YAML.
set -euo pipefail

exec /opt/eda2cw-venv/bin/python /opt/eda2cw/scripts/create_job.py "$@"
