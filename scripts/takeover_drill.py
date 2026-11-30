"""Takeover drill: lost main container, late reports, and slow-task heartbeats.

Store-level scripted counterpart of the compose demo. It exercises, with
deterministic timing:

1. 失联接管 - the holder registers the file and vanishes; after the lease a
   healthy container takes over the same attempt, reuses the registered file
   and performs the planned exit;
2. 迟到回报 - the crashed holder's late exit/produced/heartbeat reports are
   rejected once a replacement holds the lease;
3. 慢任务 - a holder that keeps heartbeating is never reclaimed, even when
   the exit wait spans several lease periods;
4. uploads - a finished upload stays valid and an in-flight upload completes
   across the takeover.

Run with:  python -m scripts.takeover_drill [--seed N]
"""
from __future__ import annotations

import argparse
import hashlib
import random
import tempfile
import time
from pathlib import Path

from app.sample import render_reconciliation
from app.state import RunStore, UploadJob, sha256_file

LEASE = 0.5  # seconds; small so the drill runs fast


def produce(store: RunStore, run, job) -> str:
    data = render_reconciliation(run_id=run.run_id, attempt=run.attempt, lines=run.lines)
    path = store.producer_path(run)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    digest = hashlib.sha256(data).hexdigest()
    res = store.register_produced(
        run.run_id,
        attempt_token=job["attempt_token"],
        sha256=digest,
        size=len(data),
        producer_token=job["producer_token"],
    )
    assert res["accepted"], res
    return digest


def stage(job: UploadJob) -> None:
    Path(job.staging_path).parent.mkdir(parents=True, exist_ok=True)
    Path(job.staging_path).write_bytes(Path(job.source_path).read_bytes())


def expire_holder(store: RunStore, run) -> None:
    """Fast-forward: the holder's last sign of life is now beyond the lease."""
    run.producer_heartbeat_at = time.monotonic() - store.producer_lease_s - 1


def scenario_takeover_with_completed_upload(store: RunStore) -> None:
    print("--- scenario 1: takeover after crash, completed upload stays valid")
    run = store.create_run(
        filename="recon.csv", lines=48, plan={"order": "sidecar_first", "main_exit_code": 0}
    )
    job1 = store.claim_producer()
    assert job1 and job1["resume"] is False
    digest = produce(store, run, job1)

    up = store.claim_sidecar()
    stage(up)
    assert store.complete_upload(up, success=True)["accepted"]
    assert run.phase.value == "awaiting_main"
    print(f"registered + uploaded; holder crashes now (sha {digest[:12]}…)")

    # Holder is gone: no exit, no heartbeats. Lease still valid -> no takeover.
    assert store.claim_producer() is None
    expire_holder(store, run)

    job2 = store.claim_producer()
    assert job2 and job2["resume"] is True
    assert job2["attempt"] == 1 and job2["attempt_token"] == job1["attempt_token"]
    assert job2["producer_token"] != job1["producer_token"]
    assert run.file_ready and run.produced_sha256 == digest and run.uploaded
    print(f"takeover: attempt {job2['attempt']} resumed, registered file reused")

    out = store.main_exit(
        run.run_id, 0,
        attempt_token=job2["attempt_token"], producer_token=job2["producer_token"],
    )
    assert out["accepted"] and run.downloadable
    assert sha256_file(run.published_path)[0] == digest
    print(f"published after takeover; sha matches the registered file ({digest[:12]}…)")


def scenario_late_reports(store: RunStore) -> None:
    print("--- scenario 2: late reports from the replaced holder are ignored")
    run = store.create_run(
        filename="recon.csv", lines=24, plan={"order": "main_first", "main_exit_code": 0}
    )
    job1 = store.claim_producer()
    produce(store, run, job1)
    expire_holder(store, run)
    job2 = store.claim_producer()
    assert job2 and job2["resume"] is True

    late_exit = store.main_exit(
        run.run_id, 0,
        attempt_token=job1["attempt_token"], producer_token=job1["producer_token"],
    )
    assert not late_exit["accepted"] and late_exit["reason"] == "stale producer"
    late_hb = store.producer_heartbeat(
        run.run_id,
        attempt_token=job1["attempt_token"], producer_token=job1["producer_token"],
    )
    assert not late_hb["accepted"]
    assert run.main_exit_code is None
    print("zombie holder's late exit + heartbeat rejected:", late_exit["reason"])

    assert store.main_exit(
        run.run_id, 0,
        attempt_token=job2["attempt_token"], producer_token=job2["producer_token"],
    )["accepted"]
    replay = store.main_exit(
        run.run_id, 1,
        attempt_token=job1["attempt_token"], producer_token=job1["producer_token"],
    )
    assert not replay["accepted"] and replay["reason"] == "stale producer"
    assert run.main_exit_code == 0
    print("current holder's exit accepted; replayed zombie exit still ignored")


def scenario_inflight_upload(store: RunStore) -> None:
    print("--- scenario 3: in-flight upload completes across the takeover")
    run = store.create_run(
        filename="recon.csv", lines=24, plan={"order": "sidecar_first", "main_exit_code": 0}
    )
    job1 = store.claim_producer()
    digest = produce(store, run, job1)
    up = store.claim_sidecar()
    assert up is not None  # claimed, in flight, not yet reported

    expire_holder(store, run)
    job2 = store.claim_producer()
    assert job2 and job2["resume"] is True
    assert run.upload_token == up.upload_token  # untouched by the takeover

    stage(up)  # the sidecar finishes after the takeover happened
    assert store.complete_upload(up, success=True)["accepted"]
    assert store.main_exit(
        run.run_id, 0,
        attempt_token=job2["attempt_token"], producer_token=job2["producer_token"],
    )["accepted"]
    assert run.downloadable and run.published_sha256 == digest
    print("in-flight upload completed normally; published")


def scenario_slow_task(store: RunStore) -> None:
    print("--- scenario 4: slow main task keeps its lease while heartbeating")
    run = store.create_run(
        filename="recon.csv", lines=16, plan={"order": "main_first", "main_delay": 99}
    )
    job = store.claim_producer()
    produce(store, run, job)
    lease = store.producer_lease_s
    # 4 lease periods of slow work, heartbeating every half lease.
    for i in range(8):
        run.producer_heartbeat_at = time.monotonic() - lease / 2
        assert store.claim_producer() is None, f"reclaimed while heartbeating (step {i})"
        assert store.producer_heartbeat(
            run.run_id,
            attempt_token=job["attempt_token"], producer_token=job["producer_token"],
        )["accepted"]
    assert run.producer_takeovers == 0
    print(f"survived {4:.0f} lease periods on heartbeats; no takeover")
    # Silence past the lease -> reclaimed.
    expire_holder(store, run)
    job2 = store.claim_producer()
    assert job2 and job2["producer_token"] != job["producer_token"]
    print("once silent past the lease, the run is reclaimed")


def scenario_random_interleave(store: RunStore, rng: random.Random) -> None:
    print("--- scenario 5: 40-step random interleave of takeover/heartbeat/exit")
    run = store.create_run(
        filename="recon.csv", lines=32, plan={"order": "sidecar_first", "main_exit_code": 0}
    )
    holders: list[dict] = []

    def current_job():
        job = store.claim_producer()
        if job is not None:
            holders.append(job)
        return job

    current_job()
    for step in range(40):
        op = rng.choice(["produce", "heartbeat", "expire", "claim", "exit", "upload"])
        holder = holders[-1] if holders else None
        if op == "produce" and holder and not run.file_ready:
            with run.lock:
                still_holder = (
                    not run.main_failed
                    and run.main_exit_code is None
                    and run.producer_token == holder["producer_token"]
                )
            if still_holder:
                produce(store, run, holder)
        elif op == "heartbeat" and holder:
            store.producer_heartbeat(
                run.run_id,
                attempt_token=holder["attempt_token"],
                producer_token=holder["producer_token"],
            )
        elif op == "expire" and holder:
            expire_holder(store, run)
        elif op == "claim":
            current_job()
        elif op == "exit" and holder:
            # A random known holder (maybe stale) reports an exit.
            zombie = rng.choice(holders)
            store.main_exit(
                run.run_id, 0,
                attempt_token=zombie["attempt_token"],
                producer_token=zombie["producer_token"],
            )
        elif op == "upload":
            job = store.claim_sidecar()
            if job is not None:
                stage(job)
                store.complete_upload(job, success=True)
    # Whatever happened, a published file must match the registered digest and
    # a successful exit of the *same* attempt.
    if run.downloadable:
        assert run.published_sha256 == run.produced_sha256
        assert sha256_file(run.published_path)[0] == run.produced_sha256
        assert run.main_exit_code == 0
    print(f"interleave done: phase={run.phase.value} takeovers={run.producer_takeovers}")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args(argv)
    rng = random.Random(args.seed)

    scenarios = (
        ("takeover", scenario_takeover_with_completed_upload),
        ("late-reports", scenario_late_reports),
        ("inflight-upload", scenario_inflight_upload),
        ("slow-task", scenario_slow_task),
        ("interleave", scenario_random_interleave),
    )
    with tempfile.TemporaryDirectory() as tmp:
        for i, (name, fn) in enumerate(scenarios):
            # One store per scenario: claims scan every run in a store, and a
            # previous scenario's leftover runs must not steal assignments.
            store = RunStore(Path(tmp) / f"s{i}-{name}", producer_lease_s=LEASE)
            if fn is scenario_random_interleave:
                fn(store, rng)
            else:
                fn(store)
    print("takeover drill: all scenarios passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
