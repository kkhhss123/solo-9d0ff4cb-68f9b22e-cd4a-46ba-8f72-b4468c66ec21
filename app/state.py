"""Run state machine for the night-time reconciliation delivery drill.

One *run* models one Kubernetes Job:

* a main container produces the reconciliation file and eventually exits;
* a sidecar uploads that file to a local upload directory.

Delivery rule (the whole point of the drill)::

    a run becomes PUBLISHED (success shown + download opened) only when the
    *same execution attempt* has both (a) a successful main-container exit
    and (b) a complete, verified sidecar upload.

Concurrency hazards handled here:

1. out-of-order completion - an upload that finishes before the main container
   exits still publishes once the main container exits 0;
2. late uploads - a result belonging to a discarded attempt (or to a superseded
   upload) is ignored and cannot change the live run's state or file;
3. failure isolation - a failed main container parks the run immediately, its
   artifacts are quarantined and never published, and a rerun starts a fresh
   attempt with a new token so old results are rejected;
4. lost main containers - a holder that stops heartbeating past its lease
   loses the assignment; a healthy container takes over the same attempt,
   reuses the already-registered file (finished and in-flight uploads stay
   valid) and performs the planned exit step, while the replaced holder's
   late reports are rejected.

Every attempt gets an unguessable ``attempt_token``; every upload gets its own
``upload_token``; every main-container lease gets a ``producer_token``. A
result must echo the relevant tokens, otherwise it is dropped.

The module is thread-safe: one RLock per run plus a store-wide RLock. The API
request handlers are the only writers; container workers interact via the API.
"""

from __future__ import annotations

import hashlib
import os
import re
import secrets
import shutil
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Optional


class Phase(str, Enum):
    """Lifecycle phase of a run."""

    PRODUCING = "producing"          # main container running, no complete upload yet
    AWAITING_MAIN = "awaiting_main"  # upload done, main container still running
    PRODUCED = "produced"            # main exited 0, upload not done yet
    UPLOADING = "uploading"          # an upload job is in flight
    RETRYING = "retrying"            # upload failed; original file may be re-uploaded
    PUBLISHED = "published"          # main success + complete upload -> downloadable
    MAIN_FAILED = "main_failed"      # main container failed; artifacts never published


TERMINAL_PHASES = frozenset({Phase.PUBLISHED, Phase.MAIN_FAILED})

_CHUNK = 64 * 1024

# A sidecar upload assignment that never reports back is reclaimed after this
# many seconds and treated as a failed upload (operator may retry).
UPLOAD_LEASE_S = 120.0

# A main-container assignment whose holder stops heartbeating is reclaimed
# after this many seconds, so a crashed producer cannot park a run forever —
# including the window *after* it registered its file and *before* it reported
# its exit. A live holder renews the lease with heartbeats, so a slow but
# healthy main container keeps its assignment past any single lease period.
PRODUCER_LEASE_S = 180.0


def now_iso() -> str:
    return (
        datetime.now(timezone.utc)
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z")
    )


def new_token() -> str:
    return secrets.token_hex(8)


def safe_filename(name: str) -> str:
    """Reduce user input to a harmless single path component."""
    name = (name or "").strip().replace("\\", "/")
    name = name.rsplit("/", 1)[-1]
    name = re.sub(r"[^A-Za-z0-9._-]+", "_", name)
    name = name.strip("._") or "reconciliation"
    return name[:80]


def sha256_file(path: str | os.PathLike[str]) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(_CHUNK)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


@dataclass
class Event:
    at: str
    kind: str
    detail: str

    def as_dict(self) -> dict[str, str]:
        return {"at": self.at, "kind": self.kind, "detail": self.detail}


@dataclass
class UploadJob:
    """A sidecar upload assignment bound to one attempt and one upload."""

    run_id: str
    attempt: int
    attempt_token: str
    upload_token: str
    source_path: str
    staging_path: str
    expected_sha256: str
    expected_bytes: int
    simulate_failure: bool = False
    upload_delay: float = 0.0


@dataclass
class Run:
    run_id: str
    filename: str
    lines: int
    created_at: str
    plan: dict[str, Any]
    # current attempt
    attempt: int = 0
    attempt_token: Optional[str] = None
    producer_claimed: bool = False
    producer_claimed_at: Optional[float] = None
    # Token of the *current* main-container lease holder. Reissued on every
    # claim, so a replaced (crashed/partitioned) holder's late reports are
    # rejected even though the attempt token stays valid for the takeover.
    producer_token: Optional[str] = None
    # Last sign of life from the holder (claim time counts as the first one).
    producer_heartbeat_at: Optional[float] = None
    producer_takeovers: int = 0
    sidecar_claimed: bool = False
    retry_armed: bool = False
    file_ready: bool = False
    produced_path: Optional[str] = None
    produced_sha256: Optional[str] = None
    produced_bytes: int = 0
    main_exit_code: Optional[int] = None
    main_failed: bool = False
    uploaded: bool = False
    upload_token: Optional[str] = None
    upload_token_at: Optional[float] = None
    upload_attempts: int = 0
    last_upload_error: Optional[str] = None
    # delivery
    published_path: Optional[str] = None
    published_sha256: Optional[str] = None
    published_bytes: int = 0
    published_at: Optional[str] = None
    download_name: Optional[str] = None
    download_token: Optional[str] = None
    # archived earlier attempts (sealed on rerun)
    history: list[dict[str, Any]] = field(default_factory=list)
    events: list[Event] = field(default_factory=list)
    lock: threading.RLock = field(default_factory=threading.RLock, repr=False)

    # -- derived state ---------------------------------------------------
    @property
    def phase(self) -> Phase:
        if self.main_failed:
            return Phase.MAIN_FAILED
        if self.published_path is not None:
            return Phase.PUBLISHED
        if self.upload_token is not None:
            return Phase.UPLOADING
        if self.uploaded and self.main_exit_code is None:
            return Phase.AWAITING_MAIN
        if self.last_upload_error:
            return Phase.RETRYING
        if self.main_exit_code == 0:
            return Phase.PRODUCED
        return Phase.PRODUCING

    @property
    def is_terminal(self) -> bool:
        return self.phase in TERMINAL_PHASES

    @property
    def downloadable(self) -> bool:
        return self.phase is Phase.PUBLISHED and self.published_path is not None

    @property
    def can_retry_upload(self) -> bool:
        """Main succeeded, upload failed -> re-upload the original file."""
        return (
            self.main_exit_code == 0
            and self.file_ready
            and not self.uploaded
            and self.upload_token is None
            and self.last_upload_error is not None
            and not self.main_failed
        )

    @property
    def can_rerun(self) -> bool:
        """A failed main container may be rerun immediately."""
        return self.phase is Phase.MAIN_FAILED

    # -- logging / serialization ----------------------------------------
    def log(self, kind: str, detail: str) -> None:
        self.events.append(Event(now_iso(), kind, detail))

    def as_dict(self, *, base_url: str = "") -> dict[str, Any]:
        download_url = None
        if self.downloadable and self.download_token:
            download_url = (
                f"{base_url}/runs/{self.run_id}/download/{self.download_token}"
            )
        return {
            "run_id": self.run_id,
            "filename": self.filename,
            "phase": self.phase.value,
            "attempt": self.attempt,
            "plan": dict(self.plan),
            "file_ready": self.file_ready,
            "main_exit_code": self.main_exit_code,
            "main_failed": self.main_failed,
            "producer_takeovers": self.producer_takeovers,
            "uploaded": self.uploaded,
            "uploading": self.upload_token is not None,
            "upload_attempts": self.upload_attempts,
            "last_upload_error": self.last_upload_error,
            "downloadable": self.downloadable,
            "download_url": download_url,
            "download_name": self.download_name,
            "produced_sha256": self.produced_sha256,
            "produced_bytes": self.produced_bytes,
            "published_sha256": self.published_sha256,
            "published_bytes": self.published_bytes,
            "published_at": self.published_at,
            "can_retry_upload": self.can_retry_upload,
            "can_rerun": self.can_rerun,
            "lines": self.lines,
            "created_at": self.created_at,
            "history": list(self.history),
            "events": [e.as_dict() for e in self.events],
        }


class RunStore:
    """Thread-safe run registry plus the drill's filesystem layout.

    ::

        data/runs/<run_id>/attempt-<n>/<filename>       producer output
        data/uploads/<run_id>/attempt-<n>/<filename>    sidecar delivery staging
        data/published/<run_id>/attempt-<n>/<filename>  immutable delivered copy
        data/rejected/<run_id>/attempt-<n>/<filename>   quarantined failed files
    """

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        producer_lease_s: Optional[float] = None,
        upload_lease_s: Optional[float] = None,
    ):
        self.root = Path(root)
        self.runs_dir = self.root / "runs"
        self.uploads_dir = self.root / "uploads"
        self.published_dir = self.root / "published"
        self.rejected_dir = self.root / "rejected"
        for directory in (
            self.runs_dir,
            self.uploads_dir,
            self.published_dir,
            self.rejected_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)
        # Leases are instance-level so tests and the compose demo can shorten
        # them (env var > explicit default constant) without monkeypatching.
        self.producer_lease_s = float(
            producer_lease_s
            if producer_lease_s is not None
            else os.environ.get("DRILL_PRODUCER_LEASE_S", PRODUCER_LEASE_S)
        )
        self.upload_lease_s = float(
            upload_lease_s
            if upload_lease_s is not None
            else os.environ.get("DRILL_UPLOAD_LEASE_S", UPLOAD_LEASE_S)
        )
        self._runs: dict[str, Run] = {}
        self._lock = threading.RLock()

    # -- creation / lookup ----------------------------------------------
    def create_run(
        self,
        *,
        filename: str = "reconciliation.csv",
        lines: int = 400,
        plan: Optional[dict[str, Any]] = None,
    ) -> Run:
        if not (0 <= lines <= 200_000):
            raise ValueError("lines must be between 0 and 200000")
        run_id = new_token()[:12]
        (self.runs_dir / run_id / "attempt-1").mkdir(parents=True, exist_ok=False)
        run = Run(
            run_id=run_id,
            filename=safe_filename(filename),
            lines=int(lines),
            created_at=now_iso(),
            plan=dict(plan or {}),
            attempt=1,
            attempt_token=new_token(),
        )
        run.log("submitted", "attempt 1 accepted; job dispatched")
        with self._lock:
            self._runs[run_id] = run
        return run

    def get(self, run_id: str) -> Optional[Run]:
        with self._lock:
            return self._runs.get(run_id)

    def list_runs(self, *, base_url: str = "") -> list[dict[str, Any]]:
        with self._lock:
            runs = list(self._runs.values())
        runs.reverse()  # newest first (insertion order is creation order)
        return [run.as_dict(base_url=base_url) for run in runs]

    # -- paths -----------------------------------------------------------
    def producer_path(self, run: Run) -> Path:
        return self.runs_dir / run.run_id / f"attempt-{run.attempt}" / run.filename

    def staging_path(self, run: Run) -> Path:
        return self.uploads_dir / run.run_id / f"attempt-{run.attempt}" / run.filename

    # -- producer (main container) --------------------------------------
    def claim_producer(self) -> Optional[dict[str, Any]]:
        """Atomically hand out one pending main-container assignment.

        If the previous holder registered the file and then vanished, the new
        holder takes over the *same* attempt: the job is marked ``resume`` so
        the worker reuses the registered source file and only performs the
        planned exit step. Uploads already finished or in flight are untouched.
        """
        with self._lock:
            runs = list(self._runs.values())
        for run in runs:
            with run.lock:
                self._expire_producer_lease(run)
                if (
                    run.is_terminal
                    or run.main_failed
                    or run.main_exit_code is not None
                    or run.producer_claimed
                ):
                    continue
                if not run.attempt_token:
                    continue
                now = time.monotonic()
                run.producer_claimed = True
                run.producer_claimed_at = now
                run.producer_heartbeat_at = now
                run.producer_token = new_token()
                resume = run.file_ready
                if resume:
                    run.producer_takeovers += 1
                    run.log(
                        "producer-takeover",
                        f"healthy main container took over attempt {run.attempt}; "
                        "reusing the registered file and continuing the planned exit step",
                    )
                else:
                    run.log(
                        "producer-dispatched",
                        f"main container for attempt {run.attempt} started",
                    )
                return {
                    "run_id": run.run_id,
                    "attempt": run.attempt,
                    "attempt_token": run.attempt_token,
                    "producer_token": run.producer_token,
                    "resume": resume,
                    "heartbeat_interval": max(0.2, self.producer_lease_s / 3.0),
                    "filename": run.filename,
                    "lines": run.lines,
                    "producer_path": str(self.producer_path(run)),
                    "plan": dict(run.plan),
                }
        return None

    def _expire_producer_lease(self, run: Run) -> None:
        """Reclaim the assignment when the holder goes silent past the lease.

        This also covers a holder that *already registered its file*: the
        attempt, the registered file, a finished upload and any in-flight
        upload all stay valid — only the right to report exits moves to a
        healthy container. A live holder heartbeats, so a slow main container
        is never reclaimed while it is still reporting in.
        """
        if not run.producer_claimed:
            return
        last_seen = (
            run.producer_heartbeat_at
            if run.producer_heartbeat_at is not None
            else run.producer_claimed_at
        )
        if last_seen is None:
            return
        if time.monotonic() - last_seen < self.producer_lease_s:
            return
        run.log(
            "producer-lease-expired",
            f"main container silent for more than {self.producer_lease_s:.0f}s; "
            "assignment reclaimed"
            + ("; registered file kept for the takeover" if run.file_ready else ""),
        )
        run.producer_claimed = False
        run.producer_claimed_at = None
        run.producer_token = None
        run.producer_heartbeat_at = None

    def producer_heartbeat(
        self,
        run_id: str,
        *,
        attempt_token: str,
        producer_token: str,
    ) -> dict[str, Any]:
        """Renew the current holder's lease. Rejected heartbeats tell the
        caller it has been replaced and must abandon the job quietly."""
        run = self.get(run_id)
        if run is None:
            return {"accepted": False, "reason": "unknown run"}
        with run.lock:
            if not attempt_token or not secrets.compare_digest(
                attempt_token, run.attempt_token or ""
            ):
                return {"accepted": False, "reason": "stale attempt"}
            if not self._producer_token_matches(run, producer_token):
                return {"accepted": False, "reason": "superseded producer"}
            if run.is_terminal or run.main_failed or run.main_exit_code is not None:
                return {"accepted": False, "reason": "run is no longer accepting heartbeats"}
            run.producer_heartbeat_at = time.monotonic()
            return {"accepted": True}

    @staticmethod
    def _producer_token_matches(run: Run, producer_token: Optional[str]) -> bool:
        """A caller that identifies as a lease holder must be the current one.

        ``producer_token=None`` means the caller never claimed one (the
        operator's manual exit fallback, older tests); those callers keep the
        historical attempt-token-only behaviour. Workers always present one.
        """
        if producer_token is None:
            return True
        if not producer_token or run.producer_token is None:
            return False
        return secrets.compare_digest(producer_token, run.producer_token)

    def register_produced(
        self,
        run_id: str,
        *,
        attempt_token: str,
        sha256: str,
        size: int,
        producer_token: Optional[str] = None,
    ) -> dict[str, Any]:
        """Main container reports that it finished writing its output file.

        The API re-reads the file from the shared volume and compares it with
        the producer's claim, so a partial or wrong file is never registered as
        a complete reconciliation.
        """
        run = self.get(run_id)
        if run is None:
            return {"accepted": False, "reason": "unknown run"}
        with run.lock:
            # Identify the caller before state checks so a replaced holder's
            # late report is classified precisely ("stale producer") even when
            # the run has already moved on or terminated.
            if not attempt_token or not secrets.compare_digest(
                attempt_token, run.attempt_token or ""
            ):
                return {"accepted": False, "reason": "stale attempt"}
            if not self._producer_token_matches(run, producer_token):
                return {"accepted": False, "reason": "stale producer"}
            if run.is_terminal or run.main_failed or run.main_exit_code is not None:
                return {"accepted": False, "reason": "run is no longer accepting output"}
            path = self.producer_path(run)
            if not path.is_file():
                return {"accepted": False, "reason": "producer file missing"}
            try:
                disk_sha, disk_size = sha256_file(path)
            except OSError as exc:
                return {"accepted": False, "reason": f"producer file unreadable: {exc}"}
            if disk_sha != sha256 or disk_size != int(size):
                return {
                    "accepted": False,
                    "reason": "producer file does not match the reported digest",
                }
            if run.file_ready:
                return {"accepted": True, "reason": "already registered"}
            run.file_ready = True
            run.produced_path = str(path)
            run.produced_sha256 = disk_sha
            run.produced_bytes = disk_size
            run.log(
                "produced",
                f"{run.filename} written ({disk_size} bytes, sha256 {disk_sha[:12]}...)",
            )
            return {"accepted": True, "reason": "registered"}

    def main_exit(
        self,
        run_id: str,
        exit_code: int,
        *,
        attempt_token: str,
        producer_token: Optional[str] = None,
    ) -> dict[str, Any]:
        """Record the main container exit.

        Failure parks the run in MAIN_FAILED and quarantines its artifacts at
        once. Success publishes immediately if the upload already completed,
        otherwise the run waits for the sidecar. A late exit report from a
        replaced lease holder is ignored (``stale producer``).
        """
        run = self.get(run_id)
        if run is None:
            return {"accepted": False, "reason": "unknown run"}
        with run.lock:
            if not attempt_token or not secrets.compare_digest(
                attempt_token, run.attempt_token or ""
            ):
                return {"accepted": False, "reason": "stale attempt"}
            if not self._producer_token_matches(run, producer_token):
                run.log(
                    "exit-ignored",
                    "late exit report from a replaced main container; ignored",
                )
                return {"accepted": False, "reason": "stale producer"}
            if run.is_terminal or run.main_failed:
                return {"accepted": False, "reason": "run is already terminal"}
            if run.main_exit_code is not None:
                return {"accepted": False, "reason": "exit already recorded"}
            code = int(exit_code)
            if code != 0:
                self._fail_attempt(run, f"main container exited {code}", code)
                return {"accepted": True, "phase": run.phase.value}
            if not run.file_ready or not run.produced_path:
                self._fail_attempt(run, "main container exited 0 without a complete file", -1)
                return {"accepted": True, "phase": run.phase.value}
            run.main_exit_code = 0
            # The exit is recorded; the holder's lease is done, so later lease
            # sweeps have nothing to reclaim for this attempt.
            run.producer_claimed = False
            run.producer_claimed_at = None
            run.producer_token = None
            run.producer_heartbeat_at = None
            run.log("main-exit", "main container exited 0")
            if run.uploaded:
                self._publish(run)
            elif run.upload_token is not None:
                run.log("state", "upload in flight; publish follows a successful upload")
            else:
                run.log("state", "waiting for the sidecar upload")
            return {"accepted": True, "phase": run.phase.value}

    def _fail_attempt(self, run: Run, reason: str, code: int) -> None:
        run.main_failed = True
        run.main_exit_code = code
        run.upload_token = None
        run.upload_token_at = None
        run.uploaded = False
        run.retry_armed = False
        run.sidecar_claimed = False
        run.producer_claimed = False
        run.producer_claimed_at = None
        run.producer_token = None
        run.producer_heartbeat_at = None
        run.log("main-exit", f"main container failed: {reason}")
        self._quarantine(run)
        self._discard_staging(run)
        run.log(
            "state",
            "run FAILED; this attempt's file is not published; "
            "late upload results will be ignored; rerun is allowed",
        )

    def _quarantine(self, run: Run) -> None:
        src_dir = self.runs_dir / run.run_id / f"attempt-{run.attempt}"
        dest_dir = self.rejected_dir / run.run_id / f"attempt-{run.attempt}"
        if not src_dir.exists():
            return
        try:
            dest_dir.parent.mkdir(parents=True, exist_ok=True)
            if dest_dir.exists():
                shutil.rmtree(dest_dir)
            src_dir.replace(dest_dir)
        except OSError as exc:
            run.log("quarantine-failed", f"could not quarantine attempt files: {exc}")
            return
        run.log(
            "quarantine",
            f"attempt {run.attempt} files moved to {dest_dir.relative_to(self.root)}; never published",
        )
        run.produced_path = None
        run.produced_sha256 = None
        run.produced_bytes = 0
        run.file_ready = False

    def _discard_staging(self, run: Run) -> None:
        stage_dir = self.uploads_dir / run.run_id / f"attempt-{run.attempt}"
        if not stage_dir.exists():
            return
        shutil.rmtree(stage_dir, ignore_errors=True)
        run.log("staging-discarded", f"staged upload for attempt {run.attempt} discarded")

    # -- sidecar ---------------------------------------------------------
    def claim_sidecar(self) -> Optional[UploadJob]:
        """Atomically hand out one eligible upload assignment."""
        with self._lock:
            runs = list(self._runs.values())
        for run in runs:
            with run.lock:
                self._expire_upload_lease(run)
                if not self._sidecar_eligible(run):
                    continue
                token = new_token()
                run.upload_token = token
                run.upload_token_at = time.monotonic()
                run.sidecar_claimed = True
                retry = run.last_upload_error is not None
                if retry:
                    run.retry_armed = False
                run.upload_attempts += 1
                fail_remaining = int(run.plan.get("upload_fail_remaining", 0) or 0)
                simulate = fail_remaining > 0
                if simulate:
                    run.plan["upload_fail_remaining"] = fail_remaining - 1
                run.log(
                    "upload-start",
                    f"sidecar upload #{run.upload_attempts} started"
                    + (" (failure injected)" if simulate else ""),
                )
                return UploadJob(
                    run_id=run.run_id,
                    attempt=run.attempt,
                    attempt_token=run.attempt_token or "",
                    upload_token=token,
                    source_path=run.produced_path or "",
                    staging_path=str(self.staging_path(run)),
                    expected_sha256=run.produced_sha256 or "",
                    expected_bytes=run.produced_bytes,
                    simulate_failure=simulate,
                    upload_delay=float(run.plan.get("upload_delay", 0) or 0),
                )
        return None

    def _sidecar_eligible(self, run: Run) -> bool:
        if run.is_terminal or run.main_failed or not run.file_ready:
            return False
        if run.uploaded or run.upload_token is not None or run.sidecar_claimed:
            return False
        if run.last_upload_error is not None and not run.retry_armed:
            return False  # a failed upload waits for an explicit retry
        order = run.plan.get("order", "main_first")
        if order == "main_first" and run.main_exit_code != 0:
            return False  # upload begins only after the main container succeeded
        return True

    def _expire_upload_lease(self, run: Run) -> None:
        """Reclaim an upload assignment whose worker died before reporting.

        A lease left over from a failed attempt is already invalidated by the
        attempt token, so this only ever runs for the live attempt. The run
        records the failure and is re-armed, letting a healthy sidecar pick the
        upload up again; the abandoned upload token is now stale, so the dead
        worker's late result is dropped.
        """
        if run.upload_token is None or run.upload_token_at is None:
            return
        if time.monotonic() - run.upload_token_at < self.upload_lease_s:
            return
        run.log("upload-lease-expired", "sidecar did not report within the lease; reclamation")
        run.upload_token = None
        run.upload_token_at = None
        run.sidecar_claimed = False
        run.uploaded = False
        run.last_upload_error = run.last_upload_error or "sidecar did not report; upload lease expired"
        run.retry_armed = True

    def complete_upload(
        self,
        job: UploadJob,
        *,
        success: bool,
        error: Optional[str] = None,
    ) -> dict[str, Any]:
        """Apply an upload result. Stale results change nothing.

        Returns ``{"accepted": bool, "phase": str, "reason": str}``.
        """
        run = self.get(job.run_id)
        if run is None:
            return {"accepted": False, "phase": "missing", "reason": "unknown run"}
        with run.lock:
            # Identify a discarded attempt before the terminal check so the
            # reason is precise: an attempt-1 result arriving after attempt 2
            # published is "stale attempt", not merely "already terminal".
            if not job.attempt_token or not secrets.compare_digest(
                job.attempt_token, run.attempt_token or ""
            ):
                run.log("upload-ignored", "late upload result from a discarded attempt; ignored")
                return {
                    "accepted": False,
                    "phase": run.phase.value,
                    "reason": "stale attempt",
                }
            if run.is_terminal:
                run.log(
                    "upload-ignored",
                    f"late upload result for a {run.phase.value} run; ignored",
                )
                return {
                    "accepted": False,
                    "phase": run.phase.value,
                    "reason": "run already terminal",
                }
            if not secrets.compare_digest(job.upload_token, run.upload_token or ""):
                run.log("upload-ignored", "upload result superseded by a newer upload; ignored")
                return {
                    "accepted": False,
                    "phase": run.phase.value,
                    "reason": "stale upload",
                }

            run.upload_token = None
            run.upload_token_at = None
            run.sidecar_claimed = False

            if not success:
                run.last_upload_error = error or "sidecar upload failed"
                run.uploaded = False
                run.retry_armed = False
                run.log("upload-failed", run.last_upload_error)
                return {
                    "accepted": True,
                    "phase": run.phase.value,
                    "reason": run.last_upload_error,
                }

            ok, reason = self._verify_staged(job)
            if not ok:
                run.last_upload_error = reason
                run.uploaded = False
                run.retry_armed = False
                run.log("upload-failed", reason)
                return {"accepted": True, "phase": run.phase.value, "reason": reason}

            run.uploaded = True
            run.last_upload_error = None
            run.log(
                "upload-done",
                f"sidecar delivered {job.expected_bytes} bytes to "
                f"{self._rel(Path(job.staging_path))} (sha256 {job.expected_sha256[:12]}...)",
            )
            if run.main_exit_code == 0:
                self._publish(run)
            elif run.main_exit_code is None:
                run.log("state", "upload finished before main exit; waiting for main container")
            return {
                "accepted": True,
                "phase": run.phase.value,
                "reason": "published" if run.downloadable else "uploaded",
            }

    def _verify_staged(self, job: UploadJob) -> tuple[bool, str]:
        staging = Path(job.staging_path)
        if not staging.exists():
            return False, "uploaded file missing from the local upload directory"
        try:
            digest, size = sha256_file(staging)
        except OSError as exc:
            return False, f"uploaded file unreadable: {exc}"
        if digest != job.expected_sha256:
            return False, "uploaded file checksum mismatch"
        if size != job.expected_bytes:
            return False, "uploaded file size mismatch"
        return True, "ok"

    # -- publish ---------------------------------------------------------
    def _publish(self, run: Run) -> None:
        """Atomically deliver the uploaded file. Idempotent per attempt."""
        if run.published_path is not None:
            return
        staging = self.staging_path(run)
        dest_dir = self.published_dir / run.run_id / f"attempt-{run.attempt}"
        dest = dest_dir / run.filename
        tmp = dest_dir / f".{run.filename}.{new_token()}.part"
        try:
            dest_dir.mkdir(parents=True, exist_ok=True)
            digest = hashlib.sha256()
            size = 0
            with open(staging, "rb") as fsrc, open(tmp, "wb") as fdst:
                while True:
                    chunk = fsrc.read(_CHUNK)
                    if not chunk:
                        break
                    digest.update(chunk)
                    size += len(chunk)
                    fdst.write(chunk)
                fdst.flush()
                os.fsync(fdst.fileno())
            if digest.hexdigest() != run.produced_sha256 or size != run.produced_bytes:
                tmp.unlink(missing_ok=True)
                raise OSError("staged file changed before publishing")
            tmp.replace(dest)
        except OSError as exc:
            tmp.unlink(missing_ok=True)
            run.uploaded = False
            run.last_upload_error = f"publish failed: {exc}"
            run.log("publish-failed", run.last_upload_error)
            return
        run.published_path = str(dest)
        run.published_sha256 = digest.hexdigest()
        run.published_bytes = size
        run.published_at = now_iso()
        run.download_name = run.filename
        run.download_token = new_token()
        run.last_upload_error = None
        run.log(
            "published",
            f"DELIVERED {run.download_name} ({size} bytes, sha256 {digest.hexdigest()[:12]}...)",
        )

    # -- operator actions ------------------------------------------------
    def retry_upload(self, run_id: str) -> dict[str, Any]:
        """Re-open a failed upload for the *same* attempt and original file."""
        run = self.get(run_id)
        if run is None:
            return {"accepted": False, "reason": "unknown run"}
        with run.lock:
            if not run.can_retry_upload:
                return {
                    "accepted": False,
                    "reason": f"run is {run.phase.value}; retry requires a successful main "
                    "container and a failed upload",
                }
            run.retry_armed = True
            run.sidecar_claimed = False
            run.log("upload-retry-requested", "operator requested re-upload of the original file")
            return {"accepted": True, "phase": run.phase.value}

    def rerun(
        self, run_id: str, *, plan_updates: Optional[dict[str, Any]] = None
    ) -> dict[str, Any]:
        """Start a fresh attempt after a main-container failure.

        The failed attempt is archived in ``history``; a new attempt token makes
        every late result from the old attempt stale. Published files are keyed
        by run + attempt, so an old attempt can never overwrite the new one.
        """
        run = self.get(run_id)
        if run is None:
            return {"accepted": False, "reason": "unknown run"}
        with run.lock:
            if not run.can_rerun:
                return {
                    "accepted": False,
                    "reason": f"run is {run.phase.value}; rerun requires a failed main container",
                }
            run.history.append(
                {
                    "attempt": run.attempt,
                    "phase": run.phase.value,
                    "main_exit_code": run.main_exit_code,
                    "upload_attempts": run.upload_attempts,
                    "reason": run.last_upload_error or "main container failed",
                }
            )
            run.log("superseded", f"attempt {run.attempt} sealed; rerun requested")
            new_plan = dict(run.plan)
            if plan_updates:
                new_plan.update(plan_updates)
            # Re-arm the optional injected upload failure for the new attempt.
            new_plan["upload_fail_remaining"] = 1 if new_plan.get("upload_fail_once") else 0
            run.main_failed = False
            run.main_exit_code = None
            run.uploaded = False
            run.upload_token = None
            run.upload_token_at = None
            run.upload_attempts = 0
            run.last_upload_error = None
            run.retry_armed = False
            run.producer_claimed = False
            run.producer_claimed_at = None
            run.producer_token = None
            run.producer_heartbeat_at = None
            run.sidecar_claimed = False
            run.file_ready = False
            run.produced_path = None
            run.produced_sha256 = None
            run.produced_bytes = 0
            run.published_path = None
            run.published_sha256 = None
            run.published_bytes = 0
            run.published_at = None
            run.download_name = None
            run.download_token = None
            run.attempt += 1
            run.attempt_token = new_token()
            run.plan = new_plan
            (self.runs_dir / run.run_id / f"attempt-{run.attempt}").mkdir(
                parents=True, exist_ok=True
            )
            run.log("rerun", f"attempt {run.attempt} accepted; main container restarting")
            return {"accepted": True, "phase": run.phase.value, "attempt": run.attempt}

    # -- download / helpers ----------------------------------------------
    def download_path(self, run_id: str, token: str) -> Optional[Path]:
        run = self.get(run_id)
        if run is None:
            return None
        with run.lock:
            if not run.downloadable or not run.download_token or not run.published_path:
                return None
            if not secrets.compare_digest(run.download_token, token):
                return None
            path = Path(run.published_path)
            return path if path.is_file() else None

    def _rel(self, path: Path) -> str:
        try:
            return str(path.relative_to(self.root))
        except ValueError:
            return str(path)
