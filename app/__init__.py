"""Flask control plane for the reconciliation delivery drill.

The web app plays the role of the Kubernetes control plane plus the night-shift
operator's console:

* it creates Jobs (runs) and lets the operator pick the ordering;
* simulated main container and sidecar processes claim work from it and report
  results over HTTP, exactly like real containers would talk to a controller;
* it shows success only after the same attempt has a successful main exit and a
  complete upload, and only then serves the download.

Routes
------
GET  /                              operator console (HTML)
GET  /api/runs                      all runs as JSON
POST /api/runs                      create a run (plan chosen in the UI)
GET  /api/runs/<id>                 one run
POST /api/runs/<id>/main-exit       manual main-container exit (fallback)
POST /api/runs/<id>/retry-upload    re-upload the original file after failure
POST /api/runs/<id>/rerun           start a fresh attempt after main failure
GET  /runs/<id>/download/<token>    download the delivered file (token-guarded)

Worker routes (token-gated, used by the simulated containers)
-------------------------------------------------------------
POST /api/jobs/claim-main           claim a pending main-container assignment
POST /api/jobs/<id>/produced        report producer output + digest
POST /api/jobs/<id>/heartbeat       renew the main-container lease
POST /api/jobs/<id>/exit            report main-container exit code
POST /api/jobs/claim-upload         claim an eligible upload assignment
POST /api/jobs/<id>/upload-result   report upload success / failure / copy

The in-process scheduler (``app/orchestrator.py``) starts the same worker loops
as threads, so a plain ``flask run`` and the tests need no container runtime.
In compose the scheduler is off and the two worker services use the HTTP routes.
"""

from __future__ import annotations

import hmac
import os
from pathlib import Path

from flask import (
    Flask,
    abort,
    jsonify,
    render_template,
    request,
    send_file,
)

from .orchestrator import Orchestrator
from .state import RunStore, UploadJob, safe_filename
from .workers import upload_job_to_dict

DATA_ROOT = Path(os.environ.get("DRILL_DATA_DIR", Path(__file__).resolve().parent.parent / "data"))
WORKER_TOKEN = os.environ.get("DRILL_WORKER_TOKEN", "local-drill-worker")


def create_app(
    *,
    data_root: str | os.PathLike[str] | None = None,
    worker_token: str | None = None,
    start_scheduler: bool | None = None,
    producer_lease_s: float | None = None,
    upload_lease_s: float | None = None,
) -> Flask:
    app = Flask(__name__, template_folder="templates", static_folder="static")
    root = Path(data_root) if data_root else DATA_ROOT
    token = worker_token or WORKER_TOKEN
    store = RunStore(
        root, producer_lease_s=producer_lease_s, upload_lease_s=upload_lease_s
    )
    orchestrator = Orchestrator(store, app.logger)
    app.extensions["store"] = store
    app.extensions["orchestrator"] = orchestrator
    app.config["WORKER_TOKEN"] = token

    if start_scheduler is None:
        start_scheduler = os.environ.get("DRILL_SCHEDULER", "1") not in ("0", "false", "no")
    if start_scheduler:
        orchestrator.start()

    # -- helpers ---------------------------------------------------------
    def base_url() -> str:
        return request.host_url.rstrip("/")

    def require_worker():
        supplied = request.headers.get("X-Drill-Worker", "")
        if not hmac.compare_digest(supplied, app.config["WORKER_TOKEN"]):
            abort(401, description="invalid worker token")

    def run_or_404(run_id: str):
        run = store.get(run_id)
        if run is None:
            abort(404, description="unknown run")
        return run

    def json_run(run):
        return jsonify(run.as_dict(base_url=base_url()))

    # -- UI --------------------------------------------------------------
    @app.get("/")
    def index():
        return render_template("index.html")

    # -- run API ---------------------------------------------------------
    @app.get("/api/runs")
    def list_runs():
        return jsonify({"runs": store.list_runs(base_url=base_url())})

    @app.post("/api/runs")
    def create_run():
        body = request.get_json(silent=True) or {}
        try:
            lines = int(body.get("lines", 400))
        except (TypeError, ValueError):
            return jsonify({"error": "lines must be an integer"}), 400
        filename = safe_filename(str(body.get("filename") or "reconciliation.csv"))
        order = body.get("order") or "main_first"
        if order not in ("main_first", "sidecar_first"):
            return jsonify({"error": "order must be main_first or sidecar_first"}), 400
        try:
            main_delay = max(0.0, float(body.get("main_delay", 0) or 0))
            upload_delay = max(0.0, float(body.get("upload_delay", 0) or 0))
            produce_delay = max(0.0, float(body.get("produce_delay", 0) or 0))
        except (TypeError, ValueError):
            return jsonify({"error": "delays must be numbers"}), 400
        try:
            main_exit = int(body.get("main_exit_code", 0) or 0)
        except (TypeError, ValueError):
            return jsonify({"error": "main_exit_code must be an integer"}), 400
        upload_fail_once = bool(body.get("upload_fail_once", False))
        plan = {
            "order": order,
            "main_delay": main_delay,
            "upload_delay": upload_delay,
            "produce_delay": produce_delay,
            "main_exit_code": main_exit,
            "upload_fail_once": upload_fail_once,
            "upload_fail_remaining": 1 if upload_fail_once else 0,
            "main_crash_after_produce": bool(body.get("main_crash_after_produce", False)),
        }
        try:
            run = store.create_run(filename=filename, lines=lines, plan=plan)
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        orchestrator.wake()
        return json_run(run), 201

    @app.get("/api/runs/<run_id>")
    def get_run(run_id: str):
        return json_run(run_or_404(run_id))

    @app.post("/api/runs/<run_id>/main-exit")
    def manual_main_exit(run_id: str):
        """Operator fallback for "arrange the main container's exit" in the UI."""
        run = run_or_404(run_id)
        body = request.get_json(silent=True) or {}
        try:
            code = int(body.get("exit_code", 0))
        except (TypeError, ValueError):
            return jsonify({"error": "exit_code must be an integer"}), 400
        with run.lock:
            token_now = run.attempt_token
        result = store.main_exit(run_id, code, attempt_token=token_now or "")
        orchestrator.wake()
        return jsonify(result), (200 if result.get("accepted") else 409)

    @app.post("/api/runs/<run_id>/retry-upload")
    def retry_upload(run_id: str):
        run_or_404(run_id)
        result = store.retry_upload(run_id)
        orchestrator.wake()
        return jsonify(result), (200 if result.get("accepted") else 409)

    @app.post("/api/runs/<run_id>/rerun")
    def rerun(run_id: str):
        run_or_404(run_id)
        body = request.get_json(silent=True) or {}
        result = store.rerun(run_id, plan_updates=body.get("plan") or None)
        orchestrator.wake()
        return jsonify(result), (200 if result.get("accepted") else 409)

    # -- download --------------------------------------------------------
    @app.get("/runs/<run_id>/download/<token>")
    def download(run_id: str, token: str):
        path = store.download_path(run_id, token)
        if path is None:
            abort(404, description="file not available")
        run = store.get(run_id)
        name = run.download_name if run else path.name
        return send_file(
            path,
            mimetype="text/csv",
            as_attachment=True,
            download_name=name,
            etag=run.published_sha256 if run else None,
            conditional=True,
        )

    # -- worker API ------------------------------------------------------
    @app.post("/api/jobs/claim-main")
    def claim_main():
        require_worker()
        job = store.claim_producer()
        return jsonify({"job": job})

    @app.post("/api/jobs/<run_id>/produced")
    def produced(run_id: str):
        require_worker()
        body = request.get_json(silent=True) or {}
        try:
            result = store.register_produced(
                run_id,
                attempt_token=str(body.get("attempt_token", "")),
                sha256=str(body.get("sha256", "")),
                size=int(body.get("size", -1)),
                producer_token=body.get("producer_token"),
            )
        except (TypeError, ValueError):
            return jsonify({"accepted": False, "reason": "bad size"}), 400
        orchestrator.wake()
        return jsonify(result), (200 if result.get("accepted") else 409)

    @app.post("/api/jobs/<run_id>/heartbeat")
    def heartbeat(run_id: str):
        """Main-container lease renewal from the current holder."""
        require_worker()
        body = request.get_json(silent=True) or {}
        result = store.producer_heartbeat(
            run_id,
            attempt_token=str(body.get("attempt_token", "")),
            producer_token=str(body.get("producer_token", "") or ""),
        )
        return jsonify(result), (200 if result.get("accepted") else 409)

    @app.post("/api/jobs/<run_id>/exit")
    def exit_code(run_id: str):
        require_worker()
        body = request.get_json(silent=True) or {}
        try:
            code = int(body.get("exit_code", 0))
        except (TypeError, ValueError):
            return jsonify({"accepted": False, "reason": "exit_code must be an integer"}), 400
        result = store.main_exit(
            run_id,
            code,
            attempt_token=str(body.get("attempt_token", "")),
            producer_token=body.get("producer_token"),
        )
        orchestrator.wake()
        return jsonify(result), (200 if result.get("accepted") else 409)

    @app.post("/api/jobs/claim-upload")
    def claim_upload():
        require_worker()
        job = store.claim_sidecar()
        if job is None:
            return jsonify({"job": None})
        return jsonify({"job": upload_job_to_dict(job)})

    @app.post("/api/jobs/<run_id>/upload-result")
    def upload_result(run_id: str):
        require_worker()
        body = request.get_json(silent=True) or {}
        run_or_404(run_id)
        job = UploadJob(
            run_id=run_id,
            attempt=int(body.get("attempt", -1)),
            attempt_token=str(body.get("attempt_token", "")),
            upload_token=str(body.get("upload_token", "")),
            source_path=str(body.get("source_path", "")),
            staging_path=str(body.get("staging_path", "")),
            expected_sha256=str(body.get("expected_sha256", "")),
            expected_bytes=int(body.get("expected_bytes", -1)),
        )
        result = store.complete_upload(
            job,
            success=bool(body.get("success", False)),
            error=body.get("error"),
        )
        orchestrator.wake()
        return jsonify(result), (200 if result.get("accepted") else 409)

    @app.get("/api/healthz")
    def healthz():
        return jsonify({"ok": True, "runs": len(store.list_runs())})

    return app


# The app is exposed as a factory (`app:create_app()`) so importing this module
# never creates a data directory or starts worker threads; gunicorn, tests and
# the dev server each build their own instance.
