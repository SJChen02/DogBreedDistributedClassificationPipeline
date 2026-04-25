#!/usr/bin/env python3
"""Run distributed image inference for one job with Spark.

This host-side helper fetches pending manifest rows, distributes inference
across Spark executors with torchvision models, and writes results back to
Postgres.
"""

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
DEFAULT_TTA_MODE = "multiscale_10crop"

MODEL_SPECS = {
    "resnet50_imagenet1k_v2": {
        "builder": "resnet50",
        "weights_enum": "ResNet50_Weights.IMAGENET1K_V2",
        "display_name": "resnet50",
        "display_weights": "imagenet1k v2",
        "default_batch_size": 8,
        "tta_resize_scales": [232, 288],
    },
    "convnext_large_imagenet1k_v1": {
        "builder": "convnext_large",
        "weights_enum": "ConvNeXt_Large_Weights.IMAGENET1K_V1",
        "display_name": "convnext_large",
        "display_weights": "imagenet1k v1",
        "default_batch_size": 2,
        "tta_resize_scales": [232, 288],
    },
}
DEFAULT_MODEL_NAME = "convnext_large_imagenet1k_v1"
SUPPORTED_TTA_MODES = ("none", "10crop", "multiscale_10crop")


# --- model helpers ----------------------------------------------------------

def supported_model_keys():
    # Return the allowed model names in stable sorted order for CLI use.
    return sorted(MODEL_SPECS)


def resolve_model_spec(model_name: str) -> dict:
    # Validate the model name and return its configured runtime settings.
    key = model_name.strip().lower()
    if key not in MODEL_SPECS:
        raise ValueError(
            f"unsupported model '{model_name}'. "
            f"Supported values: {', '.join(supported_model_keys())}"
        )
    return {"key": key, **MODEL_SPECS[key]}


def format_model_label(model_name: str) -> str:
    # Format a readable model label for logs and UI output.
    spec = resolve_model_spec(model_name)
    return f"{spec['display_name']} ({spec['display_weights']})"


def tta_resize_scales(model_name: str, tta_mode: str) -> list[int]:
    # Return the resize scales needed for the selected TTA mode.
    spec = resolve_model_spec(model_name)
    base_scales = list(spec["tta_resize_scales"])
    if tta_mode == "none":
        return []
    if tta_mode == "10crop":
        return base_scales[:1]
    if tta_mode == "multiscale_10crop":
        return base_scales
    raise ValueError(f"unsupported tta_mode '{tta_mode}'")


def tta_views_per_image(model_name: str, tta_mode: str) -> int:
    # Return how many model views each image produces under the chosen TTA mode.
    if tta_mode == "none":
        return 1
    return 10 * len(tta_resize_scales(model_name, tta_mode))


def describe_tta(model_name: str, tta_mode: str) -> str:
    # Build a short log-friendly description of the selected TTA plan.
    if tta_mode == "none":
        return "single center-crop inference"
    scales = ", ".join(str(s) for s in tta_resize_scales(model_name, tta_mode))
    return f"{tta_views_per_image(model_name, tta_mode)} views/image across resize scales [{scales}]"


def positive_int(value: str) -> int:
    # Reject CLI integer arguments that are less than one.
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be >= 1")
    return parsed


# --- CLI + config -----------------------------------------------------------

def parse_args() -> argparse.Namespace:
    # Parse the inference job settings supplied by CWL or manual runs.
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
    p.add_argument("--tta-mode", default=DEFAULT_TTA_MODE,
                   choices=SUPPORTED_TTA_MODES,
                   help="Inference-time augmentation mode. "
                        "'multiscale_10crop' runs 10-crop TTA at two resize "
                        "scales and averages probabilities across all views.")
    p.add_argument("--torch-home", default=DEFAULT_TORCH_HOME,
                   help="TORCH_HOME on workers; weights cached here by 09-models.yml.")
    args = p.parse_args()
    # Fill in the model-specific default batch size when the caller omits one.
    model_spec = resolve_model_spec(args.model_name)
    if args.batch_size is None:
        args.batch_size = model_spec["default_batch_size"]
    return args


def load_db_env(path: str = DB_ENV_FILE) -> dict:
    # Load the database connection settings used by the driver process.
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
    # Open one psycopg2 connection using the normalized DB settings.
    return psycopg2.connect(**cfg)


# --- executor-side worker ---------------------------------------------------

def make_infer_partition(dataset_root: str,
                         torch_home: str,
                         batch_size: int,
                         model_name: str,
                         tta_mode: str):
    """Factory that closes over config and returns the mapPartitions callable."""
    # Bind static job settings once and reuse them inside every Spark partition.
    model_spec = resolve_model_spec(model_name)

    def infer_partition(rows_iter):
        # Load model state on the executor and infer one Spark partition at a time.
        os.environ["TORCH_HOME"] = torch_home

        import torch
        from PIL import Image
        from torchvision.models import get_model, get_weight
        from torchvision.transforms import functional as F

        torch.set_num_threads(1)  # one thread per Spark task; avoids BLAS oversubscription

        weights = get_weight(model_spec["weights_enum"])
        categories = weights.meta["categories"]
        preprocess = weights.transforms()
        mean = list(preprocess.mean)
        std = list(preprocess.std)
        interpolation = preprocess.interpolation
        crop_size = int(
            preprocess.crop_size[0]
            if isinstance(preprocess.crop_size, (list, tuple))
            else preprocess.crop_size
        )
        # Precompute the resize scales so each image uses the same TTA plan.
        active_tta_scales = tta_resize_scales(model_name, tta_mode)

        model = get_model(model_spec["builder"], weights=weights)
        model.eval()

        def build_tta_views(image):
            # Generate all crops and flips that will be averaged for one image.
            view_tensors = []
            for resize_scale in active_tta_scales:
                resized = F.resize(
                    image,
                    resize_scale,
                    interpolation=interpolation,
                    antialias=True,
                )
                for crop in F.five_crop(resized, crop_size):
                    tensor = F.pil_to_tensor(crop).to(dtype=torch.float32).div_(255.0)
                    view_tensors.append(F.normalize(tensor, mean=mean, std=std))

                flipped = F.hflip(resized)
                for crop in F.five_crop(flipped, crop_size):
                    tensor = F.pil_to_tensor(crop).to(dtype=torch.float32).div_(255.0)
                    view_tensors.append(F.normalize(tensor, mean=mean, std=std))
            return view_tensors

        def run_batch(batch_records):
            """batch_records: [(manifest_id, relative_path), ...] of size <= batch_size."""
            # Run one small batch and yield normalized success/failure tuples.
            if tta_mode != "none":
                # Run one image at a time so TTA does not blow up worker memory.
                for mid, rel in batch_records:
                    abs_path = os.path.join(dataset_root, rel)
                    try:
                        with Image.open(abs_path) as im:
                            rgb = im.convert("RGB")
                            view_batch = torch.stack(build_tta_views(rgb))
                        with torch.no_grad():
                            logits = model(view_batch)
                            probs = torch.softmax(logits, dim=1)
                            avg_probs = probs.mean(dim=0)
                            conf, cls = torch.max(avg_probs, dim=0)
                        yield (mid, "ok", categories[int(cls)], float(conf), None)
                    except Exception as e:  # noqa: BLE001
                        yield (mid, "fail", None, None,
                               f"tta: {type(e).__name__}: {e}"[:500])
                return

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
            # Accumulate manifest rows until the executor-side batch is full.
            buffer.append(row)
            if len(buffer) >= batch_size:
                yield from run_batch(buffer)
                buffer = []
        if buffer:
            yield from run_batch(buffer)

    return infer_partition


# --- driver-side DB helpers -------------------------------------------------

def mark_job_running(conn, job_id: int) -> None:
    # Mark the workflow row as running before Spark work is dispatched.
    with conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE workflow_runs SET status = 'running', started_at = now() "
            "WHERE job_id = %(job_id)s AND status IN ('pending', 'running')",
            {"job_id": job_id},
        )
        if cur.rowcount == 0:
            raise RuntimeError(
                f"job_id {job_id} is not in status pending/running; "
                "refusing to run (already completed or failed?)."
            )


def fetch_pending_manifest(conn, job_id: int):
    # Fetch only manifest rows that still need inference.
    with conn.cursor() as cur:
        cur.execute(
            "SELECT manifest_id, relative_path FROM job_manifest "
            "WHERE job_id = %(job_id)s AND status = 'pending' "
            "ORDER BY manifest_id",
            {"job_id": job_id},
        )
        return cur.fetchall()


def persist_results(conn, job_id: int, model_name: str, ok_rows, fail_rows):
    """
    ok_rows:   [(manifest_id, breed, confidence), ...]
    fail_rows: [(manifest_id, error_message), ...]
    """
    # Bulk-write inference output and update manifest row statuses.
    with conn, conn.cursor() as cur:
        if ok_rows:
            # Bulk-insert successful predictions.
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

            # Mark successful manifest rows as done.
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
            # Mark failed manifest rows with their error.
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
    # Mark the workflow row as completed or failed once driver-side work ends.
    assert status in ("completed", "failed"), status
    with conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE workflow_runs "
            "SET status = %(status)s, finished_at = now(), "
            "error_message = COALESCE(%(error_message)s, error_message) "
            "WHERE job_id = %(job_id)s",
            {
                "status": status,
                "error_message": error_message,
                "job_id": job_id,
            },
        )


# --- main -------------------------------------------------------------------

def main() -> int:
    # Fetch pending rows, run Spark inference, and persist the final outcome.
    args = parse_args()
    model_spec = resolve_model_spec(args.model_name)
    db_cfg = load_db_env()

    # Load the initial manifest snapshot before starting Spark.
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
        f"tta={args.tta_mode} ({describe_tta(args.model_name, args.tta_mode)}), "
        f"{len(manifest)} pending images, {args.partitions} partitions, "
        f"inner batch {args.batch_size}",
        file=sys.stderr,
    )

    # Configure a one-core-per-executor Spark app for stable CPU-only inference.
    conf = (SparkConf()
            .setAppName(f"eda2cw-inference-job-{args.job_id}-{model_spec['builder']}")
            .set("spark.task.maxFailures", "3")
            .set("spark.executor.cores", "1"))
    sc = SparkContext(conf=conf)

    t0 = time.time()
    try:
        # Spread manifest rows across Spark partitions and collect all results back.
        rdd = sc.parallelize(manifest, numSlices=args.partitions)
        infer_fn = make_infer_partition(
            dataset_root=args.dataset_root,
            torch_home=args.torch_home,
            batch_size=args.batch_size,
            model_name=args.model_name,
            tta_mode=args.tta_mode,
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
    # Split the collected tuples into success rows and failure rows for DB writes.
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
