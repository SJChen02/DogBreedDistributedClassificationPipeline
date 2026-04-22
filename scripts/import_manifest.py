#!/usr/bin/env python3
# Bulk-load a per-image manifest CSV into the job_manifest table.
#
# Runs on the host against loopback Postgres. The CSV is produced by
# prepare_manifest.py on worker-01 and scp'd to the host.
#
# Invariants (enforced; violations abort before touching job_manifest):
#   1. workflow_runs row for --job-id MUST already exist.
#      This script never fabricates one — create_job.py is the only
#      legitimate way to mint a job_id.
#   2. CSV header MUST match our expected column list exactly.
#   3. CSV first data row's job_id column MUST equal --job-id.
#      Catches "wrong CSV for this job" and "typo in --job-id" early.
#
# Restart safety:
#   DELETE FROM job_manifest WHERE job_id = %(job_id)s runs first. If a previous
#   import crashed midway, rerunning produces the same final state (wipe
#   then bulk-insert). The DELETE + COPY + UPDATE run inside a single
#   transaction — either the whole import lands or none of it does.
#
# Performance:
#   COPY is the right tool for 313k rows: psycopg2's copy_expert streams
#   the file straight to Postgres. Row-by-row INSERT would be 10-100x
#   slower for datasets of this size.
#
# Usage:
#     import_manifest.py --job-id 7 --csv /opt/eda2cw/cwl/jobs/manifest-7.csv

import argparse
import csv
import sys
from pathlib import Path

import psycopg2

DEFAULT_ENV_FILE = Path("/etc/eda2cw/db.env")

# Must match the header prepare_manifest.py emits (exact order, exact names).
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
    """Validate header and first data row's job_id. Raises ValueError on mismatch."""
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
        conn = psycopg2.connect(
            host=env["DB_HOST"], port=env["DB_PORT"],
            dbname=env["DB_NAME"], user=env["DB_USER"],
            password=env["DB_PASSWORD"],
        )
    except psycopg2.Error as e:
        print(f"error: DB connection failed: {e}", file=sys.stderr)
        return 1

    columns_sql = ", ".join(CSV_COLUMNS)
    copy_sql = (
        f"COPY job_manifest ({columns_sql}) "
        f"FROM STDIN WITH (FORMAT CSV, HEADER TRUE)"
    )

    inserted = 0
    try:
        # `with conn:` commits on success, rolls back on exception.
        # Everything (parent check, delete, copy, image_count update) is
        # one atomic transaction.
        with conn:
            with conn.cursor() as cur:
                # 1. Parent row must exist.
                cur.execute(
                    "SELECT 1 FROM workflow_runs WHERE job_id = %(job_id)s",
                    {"job_id": args.job_id},
                )
                if cur.fetchone() is None:
                    raise RuntimeError(
                        f"workflow_runs row for job_id={args.job_id} does not "
                        f"exist. Run create_job.py first."
                    )

                # 2. Wipe any previous attempt's rows for this job.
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

                # 3. Stream the CSV into Postgres.
                with args.csv.open("rb") as f:
                    cur.copy_expert(copy_sql, f)
                inserted = cur.rowcount

                # 4. Stamp image_count on workflow_runs.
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
