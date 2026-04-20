#!/usr/bin/env bash
# show-db-password.sh - print the Postgres app-user password on the host.
#
# Intended use:
#   - Copy this to the host (/usr/local/bin/show-db-password or similar)
#     OR run via: ssh almalinux@<host> 'sudo bash -s' < scripts/show-db-password.sh
#
# Access control: relies on /etc/eda2cw/pg_password being mode 0600 root:root.
# Any user with sudo on host can read it; nobody else can.

set -euo pipefail

PASSWORD_FILE="/etc/eda2cw/pg_password"
ENV_FILE="/etc/eda2cw/db.env"

if [[ ! -r "$PASSWORD_FILE" ]]; then
    # Probably running without sudo; give a hint.
    if [[ $EUID -ne 0 ]]; then
        echo "error: cannot read $PASSWORD_FILE" >&2
        echo "hint:  sudo $0" >&2
        exit 1
    fi
    echo "error: $PASSWORD_FILE does not exist." >&2
    echo "       Has the 05-postgres.yml playbook been run yet?" >&2
    exit 2
fi

echo "=== Database credentials (from $ENV_FILE) ==="
if [[ -r "$ENV_FILE" ]]; then
    # Pretty-print non-password lines, then show the password separately.
    grep -v '^DB_PASSWORD=' "$ENV_FILE" || true
fi
echo "DB_PASSWORD=$(cat "$PASSWORD_FILE")"

echo ""
echo "=== Quick connect command ==="
if [[ -r "$ENV_FILE" ]]; then
    # shellcheck disable=SC1090
    source "$ENV_FILE"
    echo "PGPASSWORD='$(cat "$PASSWORD_FILE")' psql -h ${DB_HOST} -p ${DB_PORT} -U ${DB_USER} -d ${DB_NAME}"
fi
