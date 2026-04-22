#!/usr/bin/env python3
# Mint a fresh job_id for a new pipeline run.
#
# Runs on the host (10.134.12.33) against loopback Postgres. This is the ONLY
# place in the pipeline that creates a workflow_runs row — every downstream
# step (prepare_manifest, import_manifest, inference, export_results) must be
# handed the id this script prints.
#
# Design decisions:
#   - stdout = the job_id as a bare integer, so `JOB=$(create_job.py ...)`
#     works in shell / CWL without stdout parsing. ALL human-readable logs
#     go to stderr.
#   - DB credentials read from /etc/eda2cw/db.env (mode 0640 root:almalinux),
#     the same file ansible wrote in 05-postgres.yml. No connection string
#     on the CLI — secrets never touch argv / process list.
#   - `INSERT ... RETURNING job_id` in one round-trip; the BIGSERIAL sequence
#     assigns the id, we read it back. No pre-allocation, no client-side id
#     generation.
#   - status defaults to 'pending' via the CHECK-constrained column default;
#     we do not set it here, so the default + CHECK are the single source of
#     truth for the initial state.
#
# Usage:
#     create_job.py --dataset dogs-world --model resnet50 \
#                   [--dataset-url https://...] [--notes "first real run"]

import argparse
import sys
from pathlib import Path

import psycopg2

DEFAULT_ENV_FILE = Path("/etc/eda2cw/db.env")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Create a workflow_runs row and print its assigned job_id."
    )
    p.add_argument("--dataset", required=True,
                   help="workflow_runs.dataset_name value (e.g. dogs-world)")
    p.add_argument("--model", required=True,
                   help="workflow_runs.model_name value (e.g. resnet50)")
    p.add_argument("--dataset-url", default=None,
                   help="Optional workflow_runs.dataset_url (e.g. Kaggle URL)")
    p.add_argument("--notes", default=None,
                   help="Optional workflow_runs.notes (free-form operator note)")
    p.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE,
                   help=f"DB credentials env file (default: {DEFAULT_ENV_FILE})")
    return p.parse_args()


def load_db_env(path: Path) -> dict:
    """Parse a KEY=VALUE env file into a dict, validating required keys."""
    env: dict = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, _, value = line.partition("=")
        env[key.strip()] = value.strip()
    required = {"DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASSWORD"}
    missing = required - env.keys()
    if missing:
        raise KeyError(f"env file {path} missing: {sorted(missing)}")
    return env


def main() -> int:
    args = parse_args()

    if not args.env_file.is_file():
        print(f"error: env file not found: {args.env_file}", file=sys.stderr)
        return 2

    try:
        env = load_db_env(args.env_file)
    except (OSError, KeyError) as e:
        print(f"error: failed to read env file: {e}", file=sys.stderr)
        return 2

    try:
        conn = psycopg2.connect(
            host=env["DB_HOST"], port=env["DB_PORT"],
            dbname=env["DB_NAME"], user=env["DB_USER"],
            password=env["DB_PASSWORD"],
        )
    except psycopg2.Error as e:
        print(f"error: DB connection failed: {e}", file=sys.stderr)
        return 1

    try:
        # `with conn:` auto-commits on success and rolls back on exception.
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO workflow_runs "
                    "    (dataset_name, dataset_url, model_name, notes) "
                    "VALUES (%(dataset_name)s, %(dataset_url)s, %(model_name)s, %(notes)s) "
                    "RETURNING job_id",
                    {
                        "dataset_name": args.dataset,
                        "dataset_url": args.dataset_url,
                        "model_name": args.model,
                        "notes": args.notes,
                    },
                )
                (job_id,) = cur.fetchone()
    except psycopg2.Error as e:
        print(f"error: INSERT failed: {e}", file=sys.stderr)
        return 1
    finally:
        conn.close()

    print(
        f"info:  created job_id={job_id} "
        f"(dataset={args.dataset}, model={args.model}, status=pending)",
        file=sys.stderr,
    )
    print(job_id)  # stdout contract: bare integer for shell capture
    return 0


if __name__ == "__main__":
    sys.exit(main())
