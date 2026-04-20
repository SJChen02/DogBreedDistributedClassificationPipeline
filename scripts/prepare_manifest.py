#!/usr/bin/env python3
# Generate a per-image manifest CSV for a dog-breed classification job.
#
# Runs on worker-01 (where the dataset lives) as a standalone script.
# Enumerates image files on disk, joins against per-image metadata JSON,
# emits a CSV that the host will COPY into the Postgres job_manifest table.
#
# Design decisions (see viva_design_notes.md § 13):
#   - Filesystem is authoritative for "what images exist" — the metadata's
#     "path" field can be stale (e.g. claims .png when file is .jpg), so we
#     enumerate real files and look metadata up by filename stem.
#   - true_breeds is emitted as a Postgres TEXT[] literal ({"a","b"}) so
#     `COPY ... CSV` ingests it directly into the TEXT[] column.
#   - Gender and age use consensus-or-NULL across identities: if all
#     identities agree on a non-null value that's stored; disagreement or
#     any null → NULL. Defensive for multi-dog images (empirically 0 in
#     dogs-world, but the policy protects future datasets).
#   - Deterministic ordering: filenames sorted before any --limit truncation
#     so smoke tests pick the same N images every run.
#
# Usage:
#     prepare_manifest.py \
#         --job-id 1 \
#         --dataset-root /opt/datasets/lextoumbourou_dogs-world \
#         --out /var/tmp/manifest-1.csv
#     [--limit N]                optional; process only the first N images
#     [--progress-every N]       optional; log progress every N images (default 5000)

import argparse
import csv
import json
import sys
import time
from pathlib import Path

IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png"}


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Build per-image manifest CSV for a pipeline run.")
    p.add_argument("--job-id", type=int, required=True,
                   help="workflow_runs.job_id this manifest belongs to")
    p.add_argument("--dataset-root", type=Path, required=True,
                   help="Dataset root containing images/ and (optionally) metadata/")
    p.add_argument("--out", type=Path, required=True,
                   help="Output CSV path (parent dir must exist)")
    p.add_argument("--limit", type=int, default=None,
                   help="Process only the first N images (deterministic, sorted order)")
    p.add_argument("--progress-every", type=int, default=5000,
                   help="Log a progress line every N images (default 5000)")
    return p.parse_args()


def consolidate_breeds(identities: list) -> list:
    """Union of breeds across all identities, deduplicated, stable order."""
    seen: set = set()
    result: list = []
    for identity in identities or []:
        for breed in identity.get("breeds") or []:
            if breed not in seen:
                seen.add(breed)
                result.append(breed)
    return result


def consolidate_scalar(identities: list, key: str):
    """Consensus-or-NULL: value if every identity reports the same non-null; else None.

    Protects against fabricating data for multi-dog images where dogs disagree.
    For dogs-world (single-identity) this always collapses to identities[0][key].
    """
    if not identities:
        return None
    values = [i.get(key) for i in identities]
    non_null = [v for v in values if v is not None]
    if len(non_null) != len(values):
        return None
    return non_null[0] if len(set(non_null)) == 1 else None


def extract_location(meta: dict):
    """Prefer metadata's human-readable location_text; fall back to constructed parts."""
    text = meta.get("location_text")
    if text and text.strip():
        return text.strip()
    loc = meta.get("location") or {}
    parts = [loc.get("locality"), loc.get("admin_1"), loc.get("country_code")]
    parts = [p for p in parts if p]
    return ", ".join(parts) if parts else None


def format_pg_array(values: list):
    """Format a Python list of strings as a Postgres TEXT[] literal.

    Returns None (→ empty CSV field → Postgres NULL) if list is empty.
    Elements are wrapped in double quotes with backslash + quote escapes.
    """
    if not values:
        return None
    parts = []
    for v in values:
        escaped = v.replace("\\", "\\\\").replace('"', '\\"')
        parts.append(f'"{escaped}"')
    return "{" + ",".join(parts) + "}"


def parse_metadata(path: Path) -> dict:
    """Read one metadata JSON and extract the four manifest fields.

    Returns {'true_breeds': [...], 'true_gender': str|None,
             'true_age_months': int|None, 'true_location': str|None,
             'error': str|None}.

    On JSON parse error, returns all-None fields plus an error message.
    """
    try:
        with path.open("r", encoding="utf-8") as f:
            meta = json.load(f)
    except (json.JSONDecodeError, OSError) as e:
        return {
            "true_breeds": [],
            "true_gender": None,
            "true_age_months": None,
            "true_location": None,
            "error": f"{type(e).__name__}: {e}",
        }

    identities = meta.get("identities") or []
    return {
        "true_breeds": consolidate_breeds(identities),
        "true_gender": consolidate_scalar(identities, "gender"),
        "true_age_months": consolidate_scalar(identities, "age_in_months"),
        "true_location": extract_location(meta),
        "error": None,
    }


def main() -> int:
    args = parse_args()

    images_dir = args.dataset_root / "images"
    metadata_dir = args.dataset_root / "metadata"

    if not args.dataset_root.is_dir():
        print(f"error: --dataset-root does not exist or is not a directory: {args.dataset_root}",
              file=sys.stderr)
        return 2
    if not images_dir.is_dir():
        print(f"error: expected {images_dir} to exist", file=sys.stderr)
        return 2
    if not args.out.parent.is_dir():
        print(f"error: output directory does not exist: {args.out.parent}", file=sys.stderr)
        return 2

    metadata_available = metadata_dir.is_dir()
    if not metadata_available:
        print(f"warn:  metadata directory not found at {metadata_dir}; "
              f"all metadata fields will be NULL", file=sys.stderr)

    print(f"info:  enumerating images under {images_dir} ...", file=sys.stderr)
    t0 = time.monotonic()
    image_paths = sorted(
        p for p in images_dir.iterdir()
        if p.is_file() and p.suffix.lower() in IMAGE_EXTENSIONS
    )
    total_on_disk = len(image_paths)
    if args.limit is not None:
        image_paths = image_paths[: args.limit]
    total_to_process = len(image_paths)
    print(f"info:  {total_on_disk} images on disk, processing {total_to_process} "
          f"(sorted, limit={args.limit})", file=sys.stderr)

    matched = 0
    missing_metadata = 0
    corrupted_metadata = 0

    with args.out.open("w", encoding="utf-8", newline="") as fout:
        writer = csv.writer(fout)
        writer.writerow([
            "job_id", "image_id", "relative_path",
            "true_breeds", "true_gender", "true_age_months", "true_location",
        ])

        for idx, image_path in enumerate(image_paths, start=1):
            image_id = image_path.stem
            relative_path = f"images/{image_path.name}"

            meta_fields = {
                "true_breeds": [], "true_gender": None,
                "true_age_months": None, "true_location": None,
            }
            if metadata_available:
                meta_path = metadata_dir / f"{image_id}.json"
                if meta_path.is_file():
                    parsed = parse_metadata(meta_path)
                    if parsed["error"]:
                        corrupted_metadata += 1
                        print(f"warn:  metadata parse error for {image_id}: {parsed['error']}",
                              file=sys.stderr)
                    else:
                        matched += 1
                    meta_fields = parsed
                else:
                    missing_metadata += 1
            else:
                missing_metadata += 1

            writer.writerow([
                args.job_id,
                image_id,
                relative_path,
                format_pg_array(meta_fields["true_breeds"]) or "",
                meta_fields["true_gender"] if meta_fields["true_gender"] is not None else "",
                meta_fields["true_age_months"] if meta_fields["true_age_months"] is not None else "",
                meta_fields["true_location"] if meta_fields["true_location"] is not None else "",
            ])

            if idx % args.progress_every == 0:
                elapsed = time.monotonic() - t0
                rate = idx / elapsed if elapsed > 0 else 0
                print(f"info:  [{idx}/{total_to_process}] "
                      f"elapsed={elapsed:.1f}s rate={rate:.0f}/s "
                      f"matched={matched} missing={missing_metadata} "
                      f"corrupted={corrupted_metadata}",
                      file=sys.stderr)

    elapsed = time.monotonic() - t0
    print(f"done:  wrote {total_to_process} rows to {args.out} "
          f"in {elapsed:.1f}s "
          f"(matched={matched}, missing={missing_metadata}, "
          f"corrupted={corrupted_metadata})",
          file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
