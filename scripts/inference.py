#!/usr/bin/env python3
# Spark driver for distributed torchvision inference over a job's image manifest.
#
# Runs on the HOST (cnc, 10.134.12.33) via spark-submit. The driver:
#   1. Reads DB creds from /etc/eda2cw/db.env.
#   2. Flips workflow_runs.status pending->running, sets started_at.
#   3. Pulls pending manifest rows for --job-id from Postgres.
#   4. Parallelises them across Spark, runs mapPartitions(infer_batch).
#   5. Collects (manifest_id, ok/fail, breed, confidence, error) tuples.
#   6. Bulk-INSERTs successes into inference_results, bulk-UPDATEs job_manifest
#      statuses ('done' or 'failed' + error_message).
#   7. Flips workflow_runs.status to 'completed' (or 'failed' on uncaught exc).
#
# Supported models are intentionally limited to torchvision classification
# builders so:
#   - weights can be pre-cached offline by 09-models.yml,
#   - inference transforms come from the official weights object,
#   - output classes stay in the familiar ImageNet-1K label space.
#
# OpenCLIP / EVA-CLIP are not wired here yet because they are not drop-in
# replacements: they need a different dependency stack and a different
# prediction path (text prompts + zero-shot scoring), not just a new weight file.
#
# Usage (on host):
#   export PYSPARK_DRIVER_PYTHON=/opt/eda2cw-venv/bin/python
#   export PYSPARK_PYTHON=/opt/pytorch-venv/bin/python
#   /opt/spark/bin/spark-submit \
#       --master spark://10.134.12.33:7077 \
#       /opt/eda2cw/scripts/inference.py \
#       --job-id 1 \
#       --dataset-root /opt/datasets/lextoumbourou_dogs-world \
#       --model-name vit_h_14_imagenet1k_swag_e2e_v1

import argparse
import os
import sys
import time
import traceback
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values

from pyspark import SparkConf, SparkContext


DB_ENV_FILE = "/etc/eda2cw/db.env"
DEFAULT_TORCH_HOME = "/opt/torch-cache"
DEFAULT_PARTITIONS = 300

MODEL_SPECS = {
    "resnet50_imagenet1k_v2": {
        "builder": "resnet50",
        "weights_enum": "ResNet50_Weights.IMAGENET1K_V2",
        "display_name": "resnet50",
        "display_weights": "imagenet1k v2",
        "default_batch_size": 8,
    },
    "convnext_large_imagenet1k_v1": {
        "builder": "convnext_large",
        "weights_enum": "ConvNeXt_Large_Weights.IMAGENET1K_V1",
        "display_name": "convnext_large",
        "display_weights": "imagenet1k v1",
        "default_batch_size": 2,
    },
    "vit_h_14_imagenet1k_swag_e2e_v1": {
        "builder": "vit_h_14",
        "weights_enum": "ViT_H_14_Weights.IMAGENET1K_SWAG_E2E_V1",
        "display_name": "vit_h_14",
        "display_weights": "imagenet1k swag e2e v1",
        "default_batch_size": 1,
    },
}
DEFAULT_MODEL_NAME = "vit_h_14_imagenet1k_swag_e2e_v1"


# ---------------------------------------------------------------------------
# Model helpers
# ---------------------------------------------------------------------------

def supported_model_keys():
    return sorted(MODEL_SPECS)


def resolve_model_spec(model_name: str) -> dict:
    key = model_name.strip().lower()
    if key not in MODEL_SPECS:
        raise ValueError(
            f"unsupported model '{model_name}'. "
            f"Supported values: {', '.join(supported_model_keys())}"
        )
    return {"key": key, **MODEL_SPECS[key]}


def format_model_label(model_name: str) -> str:
    spec = resolve_model_spec(model_name)
    return f"{spec['display_name']} ({spec['display_weights']})"


def positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be >= 1")
    return parsed


# ---------------------------------------------------------------------------
# CLI + config
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run torchvision inference for a job.")
    p.add_argument("--job-id", type=int, required=True)
    p.add_argument("--dataset-root", required=True,
                   help="Absolute path to dataset root on every worker "
                        "(relative_path column is resolved against this).")
    p.add_argument("--partitions", type=positive_int, default=DEFAULT_PARTITIONS,
                   help="Spark partitions; ~1000 images per partition is a "
                        "reasonable starting point.")
    p.add_argument("--batch-size", type=positive_int, default=None,
                   help="Images batched through the model per forward pass. "
                        "If omitted, uses the selected model's safe default.")
    p.add_argument("--model-name", default=DEFAULT_MODEL_NAME,
                   choices=supported_model_keys(),
                   help="Which pretrained torchvision classifier to use.")
    p.add_argument("--torch-home", default=DEFAULT_TORCH_HOME,
                   help="TORCH_HOME on workers; weights cached here by 09-models.yml.")
    args = p.parse_args()
    model_spec = resolve_model_spec(args.model_name)
    if args.batch_size is None:
        args.batch_size = model_spec["default_batch_size"]
    return args


def load_db_env(path: str = DB_ENV_FILE) -> dict:
    env = {}
    for line in Path(path).read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, _, val = line.partition("=")
        env[key.strip()] = val.strip()
    return {
        "host": env["DB_HOST"], "port": int(env["DB_PORT"]),
        "dbname": env["DB_NAME"], "user": env["DB_USER"], "password": env["DB_PASSWORD"],
    }


def connect(cfg: dict):
    return psycopg2.connect(**cfg)


# ---------------------------------------------------------------------------
# Executor-side worker (runs inside mapPartitions)
# ---------------------------------------------------------------------------

def make_infer_partition(dataset_root: str,
                         torch_home: str,
                         batch_size: int,
                         model_name: str):
    """Factory that closes over config and returns the mapPartitions callable."""
    model_spec = resolve_model_spec(model_name)

    def infer_partition(rows_iter):
        os.environ["TORCH_HOME"] = torch_home

        import torch
        from PIL import Image
        from torchvision.models import get_model, get_weight

        torch.set_num_threads(1)  # one thread per Spark task; avoids BLAS oversubscription

        weights = get_weight(model_spec["weights_enum"])
        categories = weights.meta["categories"]
        preprocess = weights.transforms()

        model = get_model(model_spec["builder"], weights=weights)
        model.eval()

        def run_batch(batch_records):
            """batch_records: [(manifest_id, relative_path), ...] of size <= batch_size."""
            tensors, valid_indices, per_index_err = [], [], {}

            for idx, (_mid, rel) in enumerate(batch_records):
                abs_path = os.path.join(dataset_root, rel)
                try:
                    with Image.open(abs_path) as im:
                        tensors.append(preprocess(im.convert("RGB")))
                    valid_indices.append(idx)
                except Exception as e:  # noqa: BLE001
                    per_index_err[idx] = f"load: {type(e).__name__}: {e}"[:500]

            preds = {}
            if tensors:
                try:
                    with torch.no_grad():
                        logits = model(torch.stack(tensors))
                        probs = torch.softmax(logits, dim=1)
                        conf, cls = torch.max(probs, dim=1)
                    for k, src_idx in enumerate(valid_indices):
                        preds[src_idx] = (categories[int(cls[k])], float(conf[k]))
                except Exception as e:  # noqa: BLE001
                    msg = f"forward: {type(e).__name__}: {e}"[:500]
                    for src_idx in valid_indices:
                        per_index_err[src_idx] = msg

            for idx, (mid, _rel) in enumerate(batch_records):
                if idx in preds:
                    breed, confidence = preds[idx]
                    yield (mid, "ok", breed, confidence, None)
                else:
                    yield (mid, "fail", None, None, per_index_err.get(idx, "unknown"))

        buffer = []
        for row in rows_iter:
            buffer.append(row)
            if len(buffer) >= batch_size:
                yield from run_batch(buffer)
                buffer = []
        if buffer:
            yield from run_batch(buffer)

    return infer_partition


# ---------------------------------------------------------------------------
# Driver-side DB helpers
# ---------------------------------------------------------------------------

def mark_job_running(conn, job_id: int) -> None:
    with conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE workflow_runs SET status = 'running', started_at = now() "
            "WHERE job_id = %s AND status IN ('pending', 'running')",
            (job_id,),
        )
        if cur.rowcount == 0:
            raise RuntimeError(
                f"job_id {job_id} is not in status pending/running; "
                "refusing to run (already completed or failed?)."
            )


def fetch_pending_manifest(conn, job_id: int):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT manifest_id, relative_path FROM job_manifest "
            "WHERE job_id = %s AND status = 'pending' "
            "ORDER BY manifest_id",
            (job_id,),
        )
        return cur.fetchall()


def persist_results(conn, job_id: int, model_name: str, ok_rows, fail_rows):
    """
    ok_rows:   [(manifest_id, breed, confidence), ...]
    fail_rows: [(manifest_id, error_message), ...]
    """
    with conn, conn.cursor() as cur:
        if ok_rows:
            execute_values(
                cur,
                "INSERT INTO inference_results "
                "(job_id, manifest_id, predicted_breed, confidence, model_name) "
                "VALUES %s "
                "ON CONFLICT (manifest_id) DO UPDATE SET "
                "  predicted_breed = EXCLUDED.predicted_breed, "
                "  confidence = EXCLUDED.confidence, "
                "  model_name = EXCLUDED.model_name, "
                "  predicted_at = now()",
                [(job_id, mid, breed, conf, model_name) for (mid, breed, conf) in ok_rows],
                page_size=500,
            )

            execute_values(
                cur,
                "UPDATE job_manifest AS m SET "
                "  status = 'done', error_message = NULL, processed_at = now() "
                "FROM (VALUES %s) AS v(manifest_id) "
                "WHERE m.manifest_id = v.manifest_id",
                [(mid,) for (mid, _b, _c) in ok_rows],
                page_size=1000,
            )

        if fail_rows:
            execute_values(
                cur,
                "UPDATE job_manifest AS m SET "
                "  status = 'failed', error_message = v.err, processed_at = now() "
                "FROM (VALUES %s) AS v(manifest_id, err) "
                "WHERE m.manifest_id = v.manifest_id",
                fail_rows,
                page_size=1000,
            )


def mark_job_terminal(conn, job_id: int, status: str, error_message: str = None) -> None:
    assert status in ("completed", "failed"), status
    with conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE workflow_runs SET status = %s, finished_at = now(), "
            "error_message = COALESCE(%s, error_message) "
            "WHERE job_id = %s",
            (status, error_message, job_id),
        )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    args = parse_args()
    model_spec = resolve_model_spec(args.model_name)
    db_cfg = load_db_env()

    conn = connect(db_cfg)
    try:
        mark_job_running(conn, args.job_id)
        manifest = fetch_pending_manifest(conn, args.job_id)
    finally:
        conn.close()

    if not manifest:
        print(f"[inference] job {args.job_id}: no pending manifest rows, nothing to do",
              file=sys.stderr)
        conn = connect(db_cfg)
        try:
            mark_job_terminal(conn, args.job_id, "completed")
        finally:
            conn.close()
        return 0

    print(
        f"[inference] job {args.job_id}: model={model_spec['key']} "
        f"({format_model_label(args.model_name)}), "
        f"{len(manifest)} pending images, {args.partitions} partitions, "
        f"inner batch {args.batch_size}",
        file=sys.stderr,
    )

    conf = (SparkConf()
            .setAppName(f"eda2cw-inference-job-{args.job_id}-{model_spec['builder']}")
            .set("spark.task.maxFailures", "3")
            .set("spark.executor.cores", "1"))
    sc = SparkContext(conf=conf)

    t0 = time.time()
    try:
        rdd = sc.parallelize(manifest, numSlices=args.partitions)
        infer_fn = make_infer_partition(
            dataset_root=args.dataset_root,
            torch_home=args.torch_home,
            batch_size=args.batch_size,
            model_name=args.model_name,
        )
        results = rdd.mapPartitions(infer_fn).collect()
    except Exception:
        err = traceback.format_exc()
        sc.stop()
        conn = connect(db_cfg)
        try:
            mark_job_terminal(conn, args.job_id, "failed",
                              error_message=err[-1000:])
        finally:
            conn.close()
        raise
    finally:
        if sc._jsc is not None:
            sc.stop()

    elapsed = time.time() - t0
    ok_rows = [(mid, breed, conf) for (mid, kind, breed, conf, _err) in results if kind == "ok"]
    fail_rows = [(mid, err) for (mid, kind, _b, _c, err) in results if kind == "fail"]
    print(f"[inference] job {args.job_id}: {len(ok_rows)} ok, {len(fail_rows)} failed, "
          f"wallclock {elapsed:.1f}s", file=sys.stderr)

    conn = connect(db_cfg)
    try:
        persist_results(conn, args.job_id, args.model_name, ok_rows, fail_rows)
        mark_job_terminal(conn, args.job_id, "completed")
    finally:
        conn.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
