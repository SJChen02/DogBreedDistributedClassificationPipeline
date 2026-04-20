#!/usr/bin/env bash
# watch_download.sh - monitor the dataset download/extraction on worker-01.
#
# Usage:
#   ./scripts/watch_download.sh                # single snapshot
#   ./scripts/watch_download.sh --loop         # refresh every 30s
#
# Runs from any cwd - resolves the ansible directory relative to this script.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
ANSIBLE_DIR="$REPO_ROOT/ansible"

snapshot() {
    echo "=== $(date -u +'%Y-%m-%dT%H:%M:%SZ')  worker-01 download status ==="

    echo "--- staging directory ---"
    ansible -i "$ANSIBLE_DIR/inventory.ini" worker-01 \
        -m shell -a 'ls -lh /var/tmp/dataset-staging/ 2>/dev/null || echo "(no staging dir yet)"' \
        --one-line || true

    echo "--- extracted dataset root ---"
    ansible -i "$ANSIBLE_DIR/inventory.ini" worker-01 \
        -m shell -a 'du -sh /opt/datasets/* 2>/dev/null || echo "(nothing extracted yet)"' \
        --one-line || true

    echo "--- curl / unzip processes ---"
    ansible -i "$ANSIBLE_DIR/inventory.ini" worker-01 \
        -m shell -a 'pgrep -a "curl|unzip|unarchive" || echo "(no download/extract process running)"' \
        --one-line || true

    echo "--- disk usage on /var and /opt ---"
    ansible -i "$ANSIBLE_DIR/inventory.ini" worker-01 \
        -m shell -a 'df -h /var /opt' --one-line || true

    echo ""
}

if [[ "${1:-}" == "--loop" ]]; then
    while true; do
        snapshot
        sleep 30
    done
else
    snapshot
fi
