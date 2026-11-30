"""Entrypoint for the simulated Job containers in the compose deployment.

Usage::

    python -m app.worker_main --role producer --api http://control:8080
    python -m app.worker_main --role sidecar  --api http://control:8080

The token comes from ``DRILL_WORKER_TOKEN`` (compose passes the same value to
the control plane). Both loops only talk to the control plane over HTTP; file
contents travel through the shared ``data`` volume, never through the API.
"""

from __future__ import annotations

import argparse
import os
import signal
import sys
import threading

from .workers import ApiClient, log, run_producer_loop, run_sidecar_loop


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="simulated Job container")
    parser.add_argument("--role", required=True, choices=("producer", "sidecar"))
    parser.add_argument(
        "--api",
        default=os.environ.get("DRILL_API_URL", "http://control:8080"),
        help="control-plane base URL",
    )
    parser.add_argument("--poll", type=float, default=float(os.environ.get("DRILL_POLL", "0.2")))
    parser.add_argument(
        "--max-concurrent", type=int, default=int(os.environ.get("DRILL_MAX_CONCURRENT", "4"))
    )
    args = parser.parse_args(argv)

    token = os.environ.get("DRILL_WORKER_TOKEN", "local-drill-worker")
    client = ApiClient(args.api, token=token)
    if not client.wait_ready():
        log(args.role, f"control plane at {args.api} did not become ready")
        return 1

    stop = threading.Event()

    def handle_signal(signum, _frame):
        log(args.role, f"signal {signum}; draining")
        stop.set()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    log(args.role, f"connected to {args.api}; polling for work")
    loop = run_producer_loop if args.role == "producer" else run_sidecar_loop
    loop(client, stop, poll=args.poll, max_concurrent=args.max_concurrent)
    log(args.role, "stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
