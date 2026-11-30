"""In-process orchestrator used when the drill runs as a single Flask process.

In the compose deployment the producer and the sidecar are their own services
and this orchestrator is disabled (``DRILL_SCHEDULER=0`` / no in-process
workers). For a plain ``flask run`` (and for the tests) it starts the two
worker loops as threads against the same store, so the UI is fully usable
without any container runtime.
"""

from __future__ import annotations

import logging
import threading


class Orchestrator:
    """Owns the in-process producer/sidecar worker threads."""

    def __init__(self, store, logger: logging.Logger | None = None):
        self.store = store
        self.logger = logger or logging.getLogger(__name__)
        self._workers = None
        self._started = False
        self._lock = threading.Lock()

    def start(self) -> None:
        with self._lock:
            if self._started:
                return
            # Imported here so compose mode, which never starts the scheduler,
            # does not pay for the worker module.
            from .workers import InProcessWorkers

            self._workers = InProcessWorkers(self.store).start()
            self._started = True
            self.logger.info("in-process producer/sidecar workers started")

    def wake(self) -> None:
        """Nudge the in-process workers after an operator action."""
        with self._lock:
            workers = self._workers
        if workers is not None:
            workers.wake()

    def shutdown(self, timeout: float = 5.0) -> None:
        with self._lock:
            if self._workers is not None:
                self._workers.shutdown(timeout=timeout)
                self._workers = None
            self._started = False
