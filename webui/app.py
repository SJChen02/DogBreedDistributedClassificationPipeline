"""
Flask web UI for the dog-breed classification pipeline.

Launches `cwltool` as an independent systemd unit (via `systemd-run`), so
restarting this Flask service does not kill in-flight pipeline runs.
Progress is polled from the DB; there is no in-memory job registry.

Routes:
  GET  /                   submission form (or redirect to live job)
  POST /submit             launch cwltool, redirect to /status/<id>
  POST /stop/<id>          stop the transient unit and mark the job failed
  GET  /status/<id>        rendered status page
  GET  /api/status/<id>    JSON for JS polling
  GET  /download/<id>      stream results CSV

See memory/flask_ui_spec.md for design decisions and the rationale behind
systemd-run (vs start_new_session=True, which is insufficient under systemd).
"""
import os
import re
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import psycopg2
import psycopg2.extras
import yaml
from flask import (
    Flask, abort, jsonify, redirect, render_template, request,
    send_file, url_for,
)

app = Flask(__name__)


SUPPORTED_MODELS = {
    "resnet50_imagenet1k_v2": {
        "display_name": "resnet50",
        "display_weights": "imagenet1k v2",
    },
    "convnext_large_imagenet1k_v1": {
        "display_name": "convnext_large",
        "display_weights": "imagenet1k v1",
    },
}


def format_model_label(model_name: str) -> str:
    # Convert an internal model key into the label shown in the UI.
    spec = SUPPORTED_MODELS.get(model_name)
    if spec is None:
        return model_name
    return f"{spec['display_name']} ({spec['display_weights']})"


# Inject monitoring links into every template. Derived from `request.host`
# so the links work for whichever way the user reached Flask (host-local
# browser, SSH -L tunnel, VPN direct) without any hardcoded hostnames.
@app.context_processor
def inject_monitoring_urls():
    # Inject shared template values for monitoring links and model labels.
    base_host = request.host.split(":")[0]
    return {
        "grafana_url": f"http://{base_host}:3000/d/rYdddlPWk/node-exporter-full?orgId=1&from=now-24h&to=now&refresh=1m",
        "format_model_label": format_model_label,
    }

# --- constants --------------------------------------------------------------
WEBUI_LOG_DIR  = Path("/var/log/eda2cw")
CWL_OUTPUT_DIR = Path("/opt/eda2cw/cwl/outputs")
WORKFLOW_FILE  = "/opt/eda2cw/cwl/workflows/workflow.cwl"
CWLTOOL_BIN    = "/usr/local/bin/cwltool"   # shim -> /opt/cwl-venv/bin/cwltool
EXPORT_FORMAT  = "csv"                      # hardcoded - coursework wants CSV

# dataset_name doubles as the staged directory name under /opt/datasets.
DATASET_NAME_RE = re.compile(r"^[a-zA-Z0-9._-]+$")
DATASETS_ROOT   = "/opt/datasets"

FORM_DEFAULTS = {
    "dataset_name": "lextoumbourou_dogs-world",
    "dataset_url":  "https://www.kaggle.com/datasets/lextoumbourou/dogs-world",
    "model_name":   "convnext_large_imagenet1k_v1",
    "notes":        "",
    "limit":        "",
}
LOG_TAIL_LINES = 50

# --- DB helpers -------------------------------------------------------------
# Same pattern as scripts/create_job.py: credentials live in /etc/eda2cw/db.env
# (mode 0640 root:almalinux, written by 05-postgres.yml). Flask runs as
# `almalinux` so it can read via group perms - no EnvironmentFile needed.
DB_ENV_FILE = Path("/etc/eda2cw/db.env")


def _load_db_env():
    # Read the DB credentials file into a simple key/value dictionary.
    env = {}
    for raw in DB_ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, _, value = line.partition("=")
        env[key.strip()] = value.strip()
    return env


def get_conn():
    # Open one psycopg2 connection using the configured host-side DB credentials.
    env = _load_db_env()
    return psycopg2.connect(
        host=env["DB_HOST"], port=env["DB_PORT"],
        dbname=env["DB_NAME"], user=env["DB_USER"],
        password=env["DB_PASSWORD"],
    )


def unit_file_for(job_id: int) -> Path:
    # Return the sidecar file that stores the transient systemd unit name.
    return WEBUI_LOG_DIR / f"webui-{job_id}.unit"


def write_unit_name(job_id: int, unit_name: str) -> None:
    # Persist the transient systemd unit name so the stop route can find it later.
    unit_file_for(job_id).write_text(f"{unit_name}\n", encoding="utf-8")


def read_unit_name(job_id: int) -> Optional[str]:
    # Read the saved transient systemd unit name for one job if it exists.
    try:
        return unit_file_for(job_id).read_text(encoding="utf-8").strip() or None
    except OSError:
        return None


def read_log_tail(log_path: Path, lines: int = LOG_TAIL_LINES) -> list[str]:
    # Return the last few lines from the per-job log for UI error reporting.
    try:
        with open(log_path, errors="replace") as f:
            return f.readlines()[-lines:]
    except OSError:
        return []


def extract_failure_message(log_lines: list[str]) -> str:
    # Pull the most useful short error message out of recent log lines.
    for line in reversed(log_lines):
        text = line.strip()
        if not text:
            continue
        if "error:" in text.lower():
            return text[-500:]
    for line in reversed(log_lines):
        text = line.strip()
        if "permanentFail" in text or "Traceback" in text:
            return text[-500:]
    return "Pipeline failed before inference started. Check the job log for details."


def reconcile_early_failure(conn, job_id: int) -> bool:
    """Flip pending->failed when CWL already permanentFailed before inference."""
    # Detect pipeline failures that happened before inference updated the DB state.
    log_path = WEBUI_LOG_DIR / f"webui-{job_id}.log"
    log_tail = read_log_tail(log_path, 200)
    if not log_tail:
        return False
    if not any("permanentFail" in line for line in log_tail):
        return False

    error_message = extract_failure_message(log_tail)
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE workflow_runs "
            "SET status = 'failed', finished_at = now(), "
            "error_message = %(error_message)s "
            "WHERE job_id = %(job_id)s AND status = 'pending' AND started_at IS NULL",
            {"error_message": error_message, "job_id": job_id},
        )
        updated = cur.rowcount > 0
    if updated:
        conn.commit()
    return updated


def get_running_job_id():
    """Return job_id of an active workflow_run, or None."""
    # Find the newest pending or running job, skipping stale early failures.
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT job_id, status FROM workflow_runs "
            "WHERE status IN ('pending', 'running') "
            "ORDER BY created_at DESC"
        )
        rows = cur.fetchall()

    for job_id, status in rows:
        if status == "pending":
            with get_conn() as conn:
                if reconcile_early_failure(conn, job_id):
                    continue
        return job_id
    return None


def get_max_job_id():
    # Return the current largest workflow_runs.job_id value.
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT COALESCE(MAX(job_id), 0) FROM workflow_runs")
        return cur.fetchone()[0]


def get_latest_job():
    # Fetch the most recently created workflow run for the home page summary.
    with get_conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute(
            "SELECT job_id, dataset_name, dataset_url, model_name, status, "
            "       created_at, started_at, finished_at, "
            "       results_csv_path, error_message, notes "
            "FROM workflow_runs "
            "ORDER BY created_at DESC "
            "LIMIT 1"
        )
        row = cur.fetchone()
    return dict(row) if row else None


def mark_job_failed(conn, job_id: int, error_message: str) -> None:
    # Mark one workflow run as failed and store the reason shown in the UI.
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE workflow_runs "
            "SET status = 'failed', finished_at = now(), "
            "error_message = %(error_message)s "
            "WHERE job_id = %(job_id)s AND status IN ('pending', 'running')",
            {"error_message": error_message, "job_id": job_id},
        )
    conn.commit()


def stop_job_unit(unit_name: str) -> None:
    # Ask systemd to stop the transient unit that owns one pipeline run.
    subprocess.run(
        ["sudo", "-n", "systemctl", "stop", unit_name],
        check=True,
        capture_output=True,
        text=True,
        timeout=15,
    )


# --- validation -------------------------------------------------------------
def validate_form(form):
    """Cheap obvious-mistake rejection; pipeline is the real validator."""
    # Reject clearly invalid form input before trying to launch the workflow.
    errors = {}
    name = form["dataset_name"]
    if not name:
        errors["dataset_name"] = "Required."
    elif not DATASET_NAME_RE.match(name):
        errors["dataset_name"] = (
            "Only letters, digits, dot, dash, underscore allowed "
            "(used as the staged directory name under /opt/datasets/)."
        )
    if not form["dataset_url"]:
        errors["dataset_url"] = "Required."
    if form["model_name"] not in SUPPORTED_MODELS:
        errors["model_name"] = "Unsupported model selection."
    limit = form["limit"]
    if limit:
        try:
            n = int(limit)
            if n < 1:
                errors["limit"] = "Must be a positive integer."
        except ValueError:
            errors["limit"] = "Must be a positive integer."
    return errors


# --- routes -----------------------------------------------------------------
@app.route("/")
def index():
    # Show the submission form unless a live job should take over the UI.
    running = get_running_job_id()
    if running:
        return redirect(url_for("status", job_id=running))
    return render_template(
        "index.html",
        form=FORM_DEFAULTS,
        errors={},
        banner=None,
        latest_job=get_latest_job(),
        model_choices=SUPPORTED_MODELS,
    )


@app.route("/submit", methods=["POST"])
def submit():
    # Validate form input, launch the workflow unit, and redirect to its status page.
    running = get_running_job_id()
    if running:
        return redirect(url_for("status", job_id=running))

    form = {k: request.form.get(k, "").strip() for k in FORM_DEFAULTS}
    errors = validate_form(form)
    if errors:
        return render_template(
            "index.html",
            form=form,
            errors=errors,
            banner=None,
            latest_job=get_latest_job(),
            model_choices=SUPPORTED_MODELS,
        )

    # Build CWL inputs YAML from form values + hardcoded constants.
    inputs = {
        "dataset_name":  form["dataset_name"],
        "dataset_url":   form["dataset_url"],
        "dataset_root":  f"{DATASETS_ROOT}/{form['dataset_name']}",
        "model_name":    form["model_name"],
        "notes":         form["notes"],
        "export_format": EXPORT_FORMAT,
    }
    if form["limit"]:
        inputs["limit"] = int(form["limit"])

    fd, inputs_path = tempfile.mkstemp(prefix="eda2cw-inputs-", suffix=".yml")
    with os.fdopen(fd, "w") as f:
        yaml.safe_dump(inputs, f)

    # Record pre-launch max so we can find our new job_id after create_job fires.
    max_before = get_max_job_id()

    # Launch the pipeline as its own systemd unit. See flask_ui_spec.md for
    # why start_new_session=True is NOT sufficient under systemd.
    unit_ts = int(time.time())
    unit_name = f"eda2cw-job-{unit_ts}"
    tmp_log = WEBUI_LOG_DIR / f"webui-pending-{unit_ts}.log"
    # --uid/--gid=almalinux: run the unit as almalinux, not root. The pipeline
    # SSHes into worker-01 inside prepare_manifest and must use almalinux's
    # known_hosts + id_ed25519 (root has neither). Interactive CLI runs work
    # because they already run as almalinux; sudo systemd-run without --uid
    # would run as root and fail host key verification.
    cmd = [
        "sudo", "-n",
        "systemd-run",
        f"--unit={unit_name}",
        "--uid=almalinux",
        "--gid=almalinux",
        f"--property=StandardOutput=append:{tmp_log}",
        f"--property=StandardError=append:{tmp_log}",
        CWLTOOL_BIN,
        "--outdir", str(CWL_OUTPUT_DIR),
        WORKFLOW_FILE,
        inputs_path,
    ]
    try:
        subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=15)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as e:
        detail = getattr(e, "stderr", "") or str(e)
        return render_template(
            "index.html", form=form, errors={},
            banner={"level": "error",
                    "text": f"Failed to launch pipeline: {detail.strip()[:500]}"},
            latest_job=get_latest_job(),
            model_choices=SUPPORTED_MODELS,
        )

    # Poll for the new job_id (create_job step inserts the row).
    deadline = time.time() + 15
    new_id = None
    while time.time() < deadline:
        current_max = get_max_job_id()
        if current_max > max_before:
            new_id = current_max
            break
        time.sleep(0.5)

    if new_id is None:
        return render_template(
            "index.html", form=form, errors={},
            banner={"level": "error",
                    "text": "Pipeline launched but create_job did not record a "
                            "new job within 15s. Check journald: "
                            f"journalctl -u eda2cw-job-{unit_ts}"},
            latest_job=get_latest_job(),
            model_choices=SUPPORTED_MODELS,
        )

    # Rename the log to use the real job_id (best-effort).
    final_log = WEBUI_LOG_DIR / f"webui-{new_id}.log"
    try:
        tmp_log.rename(final_log)
    except OSError:
        pass   # file may not exist yet on very fast launches; harmless

    try:
        write_unit_name(new_id, unit_name)
    except OSError:
        pass

    return redirect(url_for("status", job_id=new_id))


@app.route("/stop/<int:job_id>", methods=["POST"])
def stop(job_id):
    # Stop the transient workflow unit and mark the run as failed.
    with get_conn() as conn, conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute(
            "SELECT job_id, status FROM workflow_runs WHERE job_id = %(job_id)s",
            {"job_id": job_id},
        )
        row = cur.fetchone()
        if not row:
            abort(404)

    run_status = row["status"]
    if run_status not in ("pending", "running"):
        return redirect(url_for("status", job_id=job_id))

    unit_name = read_unit_name(job_id)
    stop_error = None
    if unit_name:
        try:
            stop_job_unit(unit_name)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as e:
            detail = getattr(e, "stderr", "") or getattr(e, "stdout", "") or str(e)
            stop_error = detail.strip()[:500]
    else:
        stop_error = "No transient unit record found for this job."

    reason = "Stopped manually from web UI."
    if stop_error:
        reason = f"{reason} systemctl stop detail: {stop_error}"

    with get_conn() as conn:
        mark_job_failed(conn, job_id, reason)

    return redirect(url_for("status", job_id=job_id))


@app.route("/status/<int:job_id>")
def status(job_id):
    # Render the HTML status page for one workflow run.
    with get_conn() as conn:
        reconcile_early_failure(conn, job_id)
        with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(
                "SELECT job_id, dataset_name, dataset_url, model_name, status, "
                "       created_at, started_at, finished_at, "
                "       results_csv_path, error_message, notes "
                "FROM workflow_runs WHERE job_id = %(job_id)s",
                {"job_id": job_id},
            )
            row = cur.fetchone()
            if not row:
                abort(404)

    return render_template("status.html", job=dict(row))


@app.route("/api/status/<int:job_id>")
def api_status(job_id):
    # Return JSON progress data for the polling logic on the status page.
    with get_conn() as conn:
        reconcile_early_failure(conn, job_id)
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status, created_at, started_at, finished_at, "
                "       error_message, results_csv_path, image_count "
                "FROM workflow_runs WHERE job_id = %(job_id)s",
                {"job_id": job_id},
            )
            row = cur.fetchone()
            if not row:
                return jsonify(error="not found"), 404
            run_status, created, started, finished, err, csv_path, image_count = row

            cur.execute(
                "SELECT status, COUNT(*) "
                "FROM job_manifest WHERE job_id = %(job_id)s GROUP BY status",
                {"job_id": job_id},
            )
            counts = {s: c for s, c in cur.fetchall()}

    total = image_count or sum(counts.values()) or 0
    done = counts.get("done", 0)
    failed = counts.get("failed", 0)
    processed = done + failed

    now = datetime.now(timezone.utc)
    end_time = finished if finished else now
    elapsed_s = (end_time - created).total_seconds() if created else 0

    # For failed runs, include tail of the per-job log for display.
    log_tail = []
    if run_status == "failed":
        log_path = WEBUI_LOG_DIR / f"webui-{job_id}.log"
        log_tail = read_log_tail(log_path)

    return jsonify(
        status=run_status,
        created_at=created.isoformat() if created else None,
        started_at=started.isoformat() if started else None,
        finished_at=finished.isoformat() if finished else None,
        elapsed_s=round(elapsed_s, 1),
        total=total,
        done=done,
        failed=failed,
        processed=processed,
        progress_pct=round(100 * processed / total, 1) if total else 0.0,
        error_message=err,
        results_csv_path=csv_path,
        log_tail="".join(log_tail),
    )


@app.route("/download/<int:job_id>")
def download(job_id):
    # Locate the exported result file for one job and stream it to the browser.
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT results_csv_path FROM workflow_runs WHERE job_id = %(job_id)s",
            {"job_id": job_id},
        )
        row = cur.fetchone()

    stored_path = Path(row[0]) if row and row[0] else None
    candidate_paths = []
    if stored_path is not None:
        candidate_paths.append(stored_path)
        candidate_paths.append(CWL_OUTPUT_DIR / stored_path.name)
    candidate_paths.append(CWL_OUTPUT_DIR / f"results-{job_id}.csv")
    candidate_paths.append(CWL_OUTPUT_DIR / f"results-{job_id}.jsonl")

    download_path = next((path for path in candidate_paths if path.exists()), None)
    if download_path is None:
        abort(404)

    if stored_path is None or stored_path != download_path:
        try:
            with get_conn() as conn, conn.cursor() as cur:
                cur.execute(
                    "UPDATE workflow_runs "
                    "SET results_csv_path = %(results_csv_path)s "
                    "WHERE job_id = %(job_id)s",
                    {
                        "results_csv_path": str(download_path),
                        "job_id": job_id,
                    },
                )
        except psycopg2.Error:
            pass

    mimetype = "text/csv" if download_path.suffix.lower() == ".csv" else "application/x-ndjson"
    return send_file(
        download_path,
        as_attachment=True,
        download_name=download_path.name,
        mimetype=mimetype,
    )


# dev-only entrypoint; prod uses gunicorn via systemd
if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)
