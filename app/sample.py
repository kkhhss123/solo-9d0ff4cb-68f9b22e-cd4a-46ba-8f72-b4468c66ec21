"""Deterministic reconciliation-file generator used by the sample main container."""
from __future__ import annotations

import random

CURRENCIES = ("CNY", "USD", "EUR", "HKD")
SETTLE_DATE = "2026-11-29"


def render_reconciliation(*, run_id: str, attempt: int, lines: int) -> bytes:
    """Return a reproducible CSV for one run attempt.

    The same ``(run_id, attempt, lines)`` always yields the same bytes, so the
    produced file, the uploaded copy and the published file can be compared by
    SHA-256. Different attempts (or runs) produce different bytes.
    """
    rng = random.Random(f"{run_id}:{attempt}:{lines}")
    out = ["settle_date,merchant_id,currency,gross_minor,fee_minor,net_minor,status"]
    for _ in range(max(0, lines)):
        gross = rng.randrange(1_000, 5_000_000)
        fee = gross * rng.randrange(1, 40) // 10_000
        out.append(
            ",".join(
                (
                    SETTLE_DATE,
                    f"M{rng.randrange(1, 99_999):06d}",
                    rng.choice(CURRENCIES),
                    str(gross),
                    str(fee),
                    str(gross - fee),
                    rng.choice(("settled", "settled", "settled", "pending")),
                )
            )
        )
    return ("\n".join(out) + "\n").encode("utf-8")
