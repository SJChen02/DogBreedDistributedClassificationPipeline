#!/usr/bin/env python3
# Export inference results for a job to CSV or JSONL.
#
# Runs on the host (10.134.12.33) against loopback Postgres. Emits one row per
# manifest entry (LEFT JOIN — rows that failed inference appear with NULL
# prediction and a populated error_message; rows still pending appear too so
# the export is a faithful snapshot of the manifest at export time).
#
# Design decisions:
#   - Server-side named cursor. A 313k-row COPY-in-memory is ~40 MB of Python
#     objects; with multiple concurrent exports the host's 8 GB footprint gets
#     uncomfortable. Named cursor streams from Postgres so peak RAM is just
#     itersize (default 2000) rows.
#   - JSONL (not a single JSON array). A 313k-object array requires the
#     reader to parse the whole file before yielding the first record; JSONL
#     is line-by-line consumable. CSV remains the default for spreadsheet /
#     notebook workflows.
#   - Updates workflow_runs.results_csv_path on success. This column is a
#     deliberate schema affordance — export_results is the one place that
#     writes it, and downstream UI / CWL steps read it to find the artifact.
#     We still write it for JSONL exports (column name is historical; it's
#     just "path of the canonical export file").
#   - stdout = the absolute output path, exactly once, after the write
#     succeeds and the DB update commits. stderr = human logs. Same shell
#     contract as create_job.py.
#   - Does NOT gate on workflow_runs.status. If the operator wants to export
#     partial results mid-run (e.g. for a sanity check during a 24h capacity
#     test), they can. A warning is printed to stderr if status != 'completed'.
#
# Usage:
#     export_results.py --job-id 1 --output /tmp/job1.csv
#     export_results.py --job-id 1 --output /tmp/job1.jsonl --format jsonl
#
# Columns emitted (in order):
#   image_id, relative_path, status, predicted_breed, confidence,
#   model_name, predicted_at, error_message,
#   true_breeds, true_gender, true_age_months, true_location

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
    d = dict(zip(COLUMNS, row))
    # psycopg2 returns TIMESTAMPTZ as datetime and TEXT[] as list; JSON needs str.
    if d["predicted_at"] is not None:
        d["predicted_at"] = d["predicted_at"].isoformat()
    return d


def write_csv(fh, cursor) -> int:
    w = csv.writer(fh)
    w.writerow(COLUMNS)
    n = 0
    for row in cursor:
        d = row_to_dict(row)
        # CSV can't nest — flatten list to semicolon-joined string.
        if isinstance(d["true_breeds"], list):
            d["true_breeds"] = ";".join(d["true_breeds"]) if d["true_breeds"] else ""
        w.writerow([d[c] for c in COLUMNS])
        n += 1
    return n


def write_jsonl(fh, cursor) -> int:
    n = 0
    for row in cursor:
        fh.write(json.dumps(row_to_dict(row), ensure_ascii=False))
        fh.write("\n")
        n += 1
    return n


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

    args.output.parent.mkdir(parents=True, exist_ok=True)
    output_path = args.output.resolve()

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
        # Sanity-check the job exists and advise if it's not completed.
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

        # Server-side cursor: streaming read.
        with conn.cursor(name=f"export_job_{args.job_id}") as cur:
            cur.itersize = args.itersize
            cur.execute(SELECT_SQL, {"job_id": args.job_id})
            with output_path.open("w", encoding="utf-8", newline="") as fh:
                if args.format == "csv":
                    n = write_csv(fh, cur)
                else:
                    n = write_jsonl(fh, cur)

        # Record the artifact path on the run.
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
