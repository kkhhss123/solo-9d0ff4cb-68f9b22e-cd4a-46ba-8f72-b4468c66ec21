"""Ad-hoc interleaving drill: retry and rerun interleaved with late results.

This is the "试跑" the hand-off asks for, exercised at the store level so the
timing is fully controlled. It prints a trace and asserts the invariants:

* only the *current* attempt's (main success + upload complete) publishes;
* a late upload result from a failed or replaced attempt changes nothing;
* the downloadable file bytes always belong to the current attempt.

Run with:  python -m scripts.interleave_drill [--seed N]
"""
from __future__ import annotations

import argparse
import hashlib
import random
import tempfile
from pathlib import Path

from app.sample import render_reconciliation
from app.state import RunStore, UploadJob, sha256_file


def produce(store: RunStore, run, *, exit_code=None) -> str:
    data = render_reconciliation(run_id=run.run_id, attempt=run.attempt, lines=run.lines)
    path = store.producer_path(run)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    digest = hashlib.sha256(data).hexdigest()
    res = store.register_produced(
        run.run_id, attempt_token=run.attempt_token, sha256=digest, size=len(data)
    )
    assert res["accepted"], res
    if exit_code is not None:
        store.main_exit(run.run_id, exit_code, attempt_token=run.attempt_token)
    return digest


def stage(store: RunStore, job: UploadJob) -> None:
    Path(job.staging_path).parent.mkdir(parents=True, exist_ok=True)
    Path(job.staging_path).write_bytes(Path(job.source_path).read_bytes())


def main(argv=None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args(argv)
    rng = random.Random(args.seed)

    with tempfile.TemporaryDirectory() as tmp:
        store = RunStore(tmp)
        run = store.create_run(filename="recon.csv", lines=64, plan={"order": "sidecar_first"})
        print(f"run {run.run_id} start plan={run.plan}")

        # Attempt 1: produce + start upload, then the main container FAILS
        # before the upload reports. The upload result is held back (late).
        produce(store, run)
        job1 = store.claim_sidecar()
        assert job1 and job1.attempt == 1
        stage(store, job1)
        store.main_exit(run.run_id, 1, attempt_token=run.attempt_token)
        assert run.phase.value == "main_failed"
        print("attempt 1: main failed; upload result now late")

        # Rerun immediately -> attempt 2. The old upload token is stale.
        assert store.rerun(run.run_id)["accepted"]
        assert run.attempt == 2
        print(f"attempt 2 started; attempt 1 token stale ({job1.attempt_token[:6]}…)")

        # The late attempt-1 upload arrives now and must be ignored.
        late = store.complete_upload(job1, success=True)
        assert not late["accepted"] and late["reason"] == "stale attempt", late
        assert run.published_path is None
        print("late attempt-1 upload ignored:", late["reason"])

        # Attempt 2: produce, main succeeds, upload is injected to fail once.
        run.plan["upload_fail_remaining"] = 1
        produce(store, run)
        store.main_exit(run.run_id, 0, attempt_token=run.attempt_token)
        job2 = store.claim_sidecar()
        assert job2 and job2.attempt == 2 and job2.simulate_failure
        store.complete_upload(job2, success=False, error="simulated sidecar upload failure")
        assert run.phase.value == "retrying" and not run.downloadable
        print("attempt 2 upload failed; operator retries the original file")

        assert store.retry_upload(run.run_id)["accepted"]
        job2b = store.claim_sidecar()
        assert job2b and job2b.attempt == 2
        stage(store, job2b)
        # A *second* upload races in with a stale token (simulate a duplicate
        # worker); only one may win.
        stale_dup = store.claim_sidecar()
        assert stale_dup is None
        res = store.complete_upload(job2b, success=True)
        assert res["accepted"] and res["reason"] == "published", res
        assert run.downloadable and run.attempt == 2
        published_sha, _ = sha256_file(run.published_path)

        # A late result replayed with the winning token must not republish or
        # change bytes.
        replay = store.complete_upload(job2b, success=True)
        assert not replay["accepted"]
        assert sha256_file(run.published_path)[0] == published_sha
        print(f"attempt 2 published sha256 {published_sha[:12]}…; replayed result ignored")

        # A *different* run's download token is useless here.
        other = store.create_run(filename="recon.csv", lines=8)
        assert store.download_path(other.run_id, run.download_token or "") is None
        print("cross-run download token rejected")

        # Random 30-step replay: interleave produce/exit/claim/complete at
        # random order, then assert the invariants hold at the end.
        for step in range(30):
            op = rng.choice(["claim", "complete", "main_exit", "produce", "rerun", "retry"])
            try:
                if op == "claim":
                    store.claim_sidecar()
                elif op == "complete":
                    # Replay one of the historical jobs with its old token.
                    store.complete_upload(job1, success=bool(step % 2))
                elif op == "main_exit":
                    with run.lock:
                        tok = run.attempt_token
                    store.main_exit(run.run_id, rng.choice([0, 1, 2]), attempt_token=tok or "")
                elif op == "produce":
                    with run.lock:
                        if not run.main_failed and run.main_exit_code is None and not run.file_ready:
                            produce(store, run)
                elif op == "rerun":
                    store.rerun(run.run_id)
                elif op == "retry":
                    store.retry_upload(run.run_id)
            except Exception as exc:  # noqa: BLE001 - the drill should never crash
                print(f"step {step} {op} raised {type(exc).__name__}: {exc}")
                raise

        # Invariants after the storm.
        if run.downloadable:
            assert run.published_sha256 == sha256_file(run.published_path)[0]
            assert run.main_exit_code == 0
        print("30-step random interleave: invariants hold")
        print("final phase:", run.phase.value, "attempt:", run.attempt)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
