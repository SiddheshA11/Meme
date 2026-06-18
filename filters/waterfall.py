"""Waterfall orchestration — runs all four phases in PAPER MODE.

PAPER-MODE CONTRACT (non-negotiable): every phase ALWAYS runs and its
result is ALWAYS persisted, even when an earlier phase affirmatively
rejected the token. We need the forward returns of tokens rejected at each
stage as a control group, to later prove whether the filters have edge.
The waterfall computes ``exit_phase`` (the first phase that WOULD have
rejected the token in live mode) but still evaluates and persists all four.

Concurrency design (the chosen option, documented):
  Phases 1 and 2 share RugCheck data — phase 2 reads the report phase 1
  cached on the token. To guarantee the cache is populated before phase 2
  reads it (and to avoid two RugCheck fetches), we run 1→2 SEQUENTIALLY as a
  pair. Phases 3 (no I/O) and 4 (DexScreener) are independent, so the pair
  and phases 3 and 4 all run CONCURRENTLY via ``asyncio.gather``. This is
  cleaner than making phase 2 await a shared future and needs no extra
  synchronization primitive.

Safety guarantees:
  * Per-phase HARD TIMEOUT of 5s (``asyncio.wait_for``). Timeout →
    ``passed=None, reason="timeout"``. One slow API never stalls the pipeline.
  * Any phase raising is caught → ``passed=None, reason="error: <Type>"``.
    The waterfall NEVER propagates an exception.
"""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Awaitable, Optional

from core.http import HTTPClient
from filters import (
    phase1_security,
    phase2_holders,
    phase3_smartmoney,
    phase4_liquidity,
    phase5_onchain,
)
from filters.types import PhaseResult
from storage import db

logger = logging.getLogger(__name__)

_PHASE_TIMEOUT = 5.0  # seconds, per phase


async def run_waterfall(
    token: Any,
    http: HTTPClient,
    cfg: Any,
    db_path: Optional[str] = None,
) -> list[PhaseResult]:
    """Evaluate all four phases for ``token`` and persist every result.

    Returns the four ``PhaseResult`` objects ordered by phase. The run-level
    verdict (``exit_phase`` and ``survived_with_unknowns``) is mirrored into
    each result's ``data`` so every persisted row is self-describing for
    analysis (phase_results rows are queried independently).
    """
    # Phases 1+2 as a sequential pair (shared RugCheck report); 3, 4, 5 solo.
    # Phase 5 (on-chain/Helius) is recorded-only and no-ops without a key.
    groups = await asyncio.gather(
        _phase_1_2_pair(token, http, cfg),
        _safe_phase(phase3_smartmoney.check(token, http, cfg), 3),
        _safe_phase(phase4_liquidity.check(token, http, cfg), 4),
        _safe_phase(phase5_onchain.check(token, http, cfg), 5),
        return_exceptions=True,
    )

    results: list[PhaseResult] = []
    # Group 0 → [r1, r2]; groups 1,2,3 → r3, r4, r5. Convert any stray exception
    # (belt-and-suspenders; _safe_phase shouldn't raise) into an unknown.
    for idx, group in enumerate(groups):
        if idx == 0:
            if isinstance(group, BaseException):
                results.append(_exc_result(1, group))
                results.append(_exc_result(2, group))
            else:
                results.extend(group)
        else:
            phase_no = idx + 2  # idx 1→phase3, idx 2→phase4, idx 3→phase5
            if isinstance(group, BaseException):
                results.append(_exc_result(phase_no, group))
            else:
                results.append(group)

    results.sort(key=lambda r: r.phase)

    # exit_phase = lowest phase that affirmatively rejected (passed is False).
    # If none did, the token survived all gates → exit_phase=None. Note this
    # includes tokens with None results, which "survive" by not being
    # affirmatively rejected — flagged via survived_with_unknowns.
    rejected = [r.phase for r in results if r.passed is False]
    exit_phase: Optional[int] = min(rejected) if rejected else None
    survived_with_unknowns = exit_phase is None and any(r.passed is None for r in results)

    for r in results:
        r.data["exit_phase"] = exit_phase
        r.data["survived_with_unknowns"] = survived_with_unknowns

    await _persist(token, results, db_path)

    logger.info(
        "Waterfall %s…%s: exit_phase=%s verdicts=%s",
        token.mint[:6], token.mint[-4:],
        exit_phase,
        [r.passed for r in results],
    )
    return results


# ---------------------------------------------------------------------------
# Phase running helpers — never raise, always return a PhaseResult
# ---------------------------------------------------------------------------

async def _safe_phase(coro: Awaitable[PhaseResult], phase_no: int) -> PhaseResult:
    """Run a phase coroutine under a hard timeout, converting any failure to
    an unknown (``passed=None``) result. Never raises."""
    try:
        return await asyncio.wait_for(coro, timeout=_PHASE_TIMEOUT)
    except asyncio.TimeoutError:
        logger.warning("Phase %d timed out after %.0fs", phase_no, _PHASE_TIMEOUT)
        return PhaseResult(phase=phase_no, passed=None, reason="timeout",
                           data={"timeout": True})
    except Exception as exc:  # noqa: BLE001 — paper mode must never crash
        logger.warning("Phase %d raised %s: %s", phase_no, type(exc).__name__, exc)
        return _exc_result(phase_no, exc)


async def _phase_1_2_pair(token: Any, http: HTTPClient, cfg: Any) -> list[PhaseResult]:
    """Run phase 1 then phase 2 sequentially (phase 2 reads phase 1's cache)."""
    r1 = await _safe_phase(phase1_security.check(token, http, cfg), 1)
    r2 = await _safe_phase(phase2_holders.check(token, http, cfg), 2)
    return [r1, r2]


def _exc_result(phase_no: int, exc: BaseException) -> PhaseResult:
    return PhaseResult(
        phase=phase_no,
        passed=None,
        reason=f"error: {type(exc).__name__}",
        data={"error": str(exc)},
    )


# ---------------------------------------------------------------------------
# Persistence — insert token then ALL four phase rows (always)
# ---------------------------------------------------------------------------

async def _persist(token: Any, results: list[PhaseResult], db_path: Optional[str]) -> None:
    await db.insert_token(
        mint=token.mint,
        pair_address=getattr(token, "pair_address", None),
        source=getattr(token, "source", "dexscreener"),
        db_path=db_path,
    )
    for r in results:
        await db.insert_phase_result(
            token_mint=token.mint,
            phase=r.phase,
            passed=r.passed,
            reason=r.reason,
            raw_json=json.dumps(r.data, default=str),
            db_path=db_path,
        )
