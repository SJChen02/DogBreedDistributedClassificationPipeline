#!/usr/bin/env python3
"""Load one manifest CSV into job_manifest.

This host-side helper bulk-loads the manifest prepared on worker-01 and updates
workflow_runs.image_count for the matching job.
"""

import argparse
import csv
import sys
from pathlib import Path

import psycopg2

DEFAULT_ENV_FILE = Path("/etc/eda2cw/db.env")

# Expected manifest CSV header.
CSV_COLUMNS = (
    "job_id",
    "image_id",
    "relative_path",
    "true_breeds",
    "true_gender",
    "true_age_months",
    "true_location",
)


def parse_args() -> argparse.Namespace:
    # Parse which manifest file to import and which job it belongs to.
    p = argparse.ArgumentParser(
        description="Bulk-load a manifest CSV into job_manifest."
    )
    p.add_argument("--job-id", type=int, required=True,
                   help="workflow_runs.job_id this CSV belongs to")
    p.add_argument("--csv", type=Path, required=True,
                   help="Path to the manifest CSV (produced by prepare_manifest.py)")
    p.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE,
                   help=f"DB credentials env file (default: {DEFAULT_ENV_FILE})")
    return p.parse_args()


def load_db_env(path: Path) -> dict:
    # Load the database connection settings required for the import.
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


def verify_csv_shape(csv_path: Path, expected_job_id: int) -> None:
    """Validate the CSV header and first row job_id."""
    # Fail early if the CSV layout or job_id does not match expectations.
    with csv_path.open(newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        try:
            header = next(reader)
        except StopIteration:
            raise ValueError(f"CSV is empty: {csv_path}")

        if header != list(CSV_COLUMNS):
            raise ValueError(
                f"CSV header mismatch.\n"
                f"  got:  {header}\n"
                f"  want: {list(CSV_COLUMNS)}"
            )

        try:
            first = next(reader)
        except StopIteration:
            raise ValueError(f"CSV has header but no data rows: {csv_path}")

        try:
            first_job_id = int(first[0])
        except (IndexError, ValueError) as e:
            raise ValueError(
                f"first data row's job_id column unparseable: {first!r}"
            ) from e

        if first_job_id != expected_job_id:
            raise ValueError(
                f"CSV first row job_id={first_job_id} does not match "
                f"--job-id {expected_job_id}. Wrong CSV, or wrong --job-id."
            )


def main() -> int:
    # Validate the CSV, bulk-load it, and sync image_count on workflow_runs.
    args = parse_args()

    if not args.csv.is_file():
        print(f"error: CSV not found: {args.csv}", file=sys.stderr)
        return 2
    if not args.env_file.is_file():
        print(f"error: env file not found: {args.env_file}", file=sys.stderr)
        return 2

    try:
        verify_csv_shape(args.csv, args.job_id)
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2

    try:
        env = load_db_env(args.env_file)
    except (OSError, KeyError) as e:
        print(f"error: failed to read env file: {e}", file=sys.stderr)
        return 2

    try:
        # Open one direct connection to Postgres for the full import transaction.
        conn = psycopg2.connect(
            host=env["DB_HOST"], port=env["DB_PORT"],
            dbname=env["DB_NAME"], user=env["DB_USER"],
            password=env["DB_PASSWORD"],
        )
    except psycopg2.Error as e:
        print(f"error: DB connection failed: {e}", file=sys.stderr)
        return 1

    # Build the COPY statement once using the expected column order.
    columns_sql = ", ".join(CSV_COLUMNS)
    copy_sql = (
        f"COPY job_manifest ({columns_sql}) "
        f"FROM STDIN WITH (FORMAT CSV, HEADER TRUE)"
    )

    inserted = 0
    try:
        # Commit on success, roll back on error.
        # Run the full import in one transaction.
        with conn:
            with conn.cursor() as cur:
                # Check the parent workflow_runs row exists.
                cur.execute(
                    "SELECT 1 FROM workflow_runs WHERE job_id = %(job_id)s",
                    {"job_id": args.job_id},
                )
                if cur.fetchone() is None:
                    raise RuntimeError(
                        f"workflow_runs row for job_id={args.job_id} does not "
                        f"exist. Run create_job.py first."
                    )

                # Clear old manifest rows for restarts.
                cur.execute(
                    "DELETE FROM job_manifest WHERE job_id = %(job_id)s",
                    {"job_id": args.job_id},
                )
                deleted = cur.rowcount
                if deleted > 0:
                    print(
                        f"info:  removed {deleted} pre-existing manifest rows "
                        f"for job_id={args.job_id} (restart)",
                        file=sys.stderr,
                    )

                # Copy the CSV into Postgres.
                with args.csv.open("rb") as f:
                    cur.copy_expert(copy_sql, f)
                inserted = cur.rowcount

                # Update workflow_runs.image_count.
                cur.execute(
                    "UPDATE workflow_runs "
                    "SET image_count = %(image_count)s "
                    "WHERE job_id = %(job_id)s",
                    {"image_count": inserted, "job_id": args.job_id},
                )
    except (psycopg2.Error, RuntimeError) as e:
        print(f"error: import failed: {e}", file=sys.stderr)
        return 1
    finally:
        if not conn.closed:
            conn.close()

    print(
        f"done:  loaded {inserted} rows into job_manifest for job_id={args.job_id}; "
        f"workflow_runs.image_count updated",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
