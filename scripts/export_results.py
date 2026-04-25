#!/usr/bin/env python3
"""Export one job's manifest and predictions to CSV or JSONL.

This host-side helper reads job_manifest plus inference_results, writes a flat
export file, and stores the export path back on workflow_runs.
"""

import argparse
import csv
import json
import sys
from pathlib import Path

import psycopg2

DEFAULT_ENV_FILE = Path("/etc/eda2cw/db.env")
DEFAULT_ITERSIZE = 2000

COLUMNS = [
    "image_id", "relative_path", "status",
    "predicted_breed", "confidence", "model_name", "predicted_at",
    "error_message",
    "true_breeds", "true_gender", "true_age_months", "true_location",
]

SELECT_SQL = """
    SELECT m.image_id,
           m.relative_path,
           m.status,
           r.predicted_breed,
           r.confidence,
           r.model_name,
           r.predicted_at,
           m.error_message,
           m.true_breeds,
           m.true_gender,
           m.true_age_months,
           m.true_location
      FROM job_manifest m
 LEFT JOIN inference_results r ON r.manifest_id = m.manifest_id
     WHERE m.job_id = %(job_id)s
  ORDER BY m.manifest_id
"""


def parse_args() -> argparse.Namespace:
    # Parse which job to export, where to write it, and which format to use.
    p = argparse.ArgumentParser(
        description="Export inference results for a job to CSV or JSONL."
    )
    p.add_argument("--job-id", type=int, required=True)
    p.add_argument("--output", type=Path, required=True,
                   help="Output file path (overwritten if it exists).")
    p.add_argument("--format", choices=("csv", "jsonl"), default="csv",
                   help="Output format (default: csv).")
    p.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE,
                   help=f"DB credentials env file (default: {DEFAULT_ENV_FILE})")
    p.add_argument("--itersize", type=int, default=DEFAULT_ITERSIZE,
                   help=f"Server-side cursor batch size (default: {DEFAULT_ITERSIZE})")
    return p.parse_args()


def load_db_env(path: Path) -> dict:
    # Load the database connection settings required for the export query.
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


def row_to_dict(row) -> dict:
    # Convert one SQL row tuple into a named dictionary for serialization.
    d = dict(zip(COLUMNS, row))
    # Convert DB values to JSON-safe types.
    if d["predicted_at"] is not None:
        d["predicted_at"] = d["predicted_at"].isoformat()
    return d


def write_csv(fh, cursor) -> int:
    # Stream query rows into one CSV file without loading them all at once.
    w = csv.writer(fh)
    w.writerow(COLUMNS)
    n = 0
    for row in cursor:
        d = row_to_dict(row)
        # Flatten lists for CSV output.
        if isinstance(d["true_breeds"], list):
            d["true_breeds"] = ";".join(d["true_breeds"]) if d["true_breeds"] else ""
        w.writerow([d[c] for c in COLUMNS])
        n += 1
    return n


def write_jsonl(fh, cursor) -> int:
    # Stream query rows into one JSON object per line.
    n = 0
    for row in cursor:
        fh.write(json.dumps(row_to_dict(row), ensure_ascii=False))
        fh.write("\n")
        n += 1
    return n


def main() -> int:
    # Validate inputs, stream the export, and save the output path on the run.
    args = parse_args()

    if not args.env_file.is_file():
        print(f"error: env file not found: {args.env_file}", file=sys.stderr)
        return 2

    try:
        env = load_db_env(args.env_file)
    except (OSError, KeyError) as e:
        print(f"error: failed to read env file: {e}", file=sys.stderr)
        return 2

    # Ensure the destination directory exists before opening the export file.
    args.output.parent.mkdir(parents=True, exist_ok=True)
    output_path = args.output.resolve()

    try:
        # Open one direct connection to Postgres for validation and streaming.
        conn = psycopg2.connect(
            host=env["DB_HOST"], port=env["DB_PORT"],
            dbname=env["DB_NAME"], user=env["DB_USER"],
            password=env["DB_PASSWORD"],
        )
    except psycopg2.Error as e:
        print(f"error: DB connection failed: {e}", file=sys.stderr)
        return 1

    try:
        # Check the job exists before exporting.
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status FROM workflow_runs WHERE job_id = %(job_id)s",
                {"job_id": args.job_id},
            )
            row = cur.fetchone()
            if row is None:
                print(f"error: no workflow_runs row for job_id={args.job_id}",
                      file=sys.stderr)
                return 1
            (job_status,) = row
            if job_status != "completed":
                print(f"warn:  job_id={args.job_id} status={job_status} "
                      f"(exporting partial/in-flight results)", file=sys.stderr)

        # Stream rows instead of loading everything at once.
        with conn.cursor(name=f"export_job_{args.job_id}") as cur:
            cur.itersize = args.itersize
            cur.execute(SELECT_SQL, {"job_id": args.job_id})
            with output_path.open("w", encoding="utf-8", newline="") as fh:
                if args.format == "csv":
                    n = write_csv(fh, cur)
                else:
                    n = write_jsonl(fh, cur)

        # Save the export path on the run row.
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE workflow_runs "
                    "SET results_csv_path = %(results_csv_path)s "
                    "WHERE job_id = %(job_id)s",
                    {
                        "results_csv_path": str(output_path),
                        "job_id": args.job_id,
                    },
                )
    except psycopg2.Error as e:
        print(f"error: DB operation failed: {e}", file=sys.stderr)
        return 1
    except OSError as e:
        print(f"error: write failed: {e}", file=sys.stderr)
        return 1
    finally:
        conn.close()

    print(f"info:  exported {n} rows for job_id={args.job_id} "
          f"format={args.format} -> {output_path}", file=sys.stderr)
    print(output_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
