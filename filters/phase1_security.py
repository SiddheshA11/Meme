"""Phase 1 — Contract & Security Forensics (RugCheck).

Queries RugCheck's free public report endpoint and evaluates four
conditions:

  1. Mint authority revoked   (``mintAuthority is None``)
  2. Freeze authority revoked (``freezeAuthority is None``)
  3. LP burned/locked %       (``markets[].lp.lpLockedPct >= cfg.min_lp_locked_pct``)
  4. No top risk flags         (no ``risks[]`` entry with level "danger" / honeypot)

Endpoint & schema verified against a live report (2026-06-15):
    GET {RUGCHECK_BASE_URL}/tokens/{mint}/report
    → {
        "mint": "...",
        "mintAuthority": null | "addr",       # also under .token.mintAuthority
        "freezeAuthority": null | "addr",      # also under .token.freezeAuthority
        "risks": [{"name","value","description","score","level"}],
        "topHolders": [{"address","owner","pct","insider", ...}],
        "markets": [{"pubkey","marketType","lp":{"lpLocked","lpLockedPct", ...}}],
        "score": N, "score_normalised": N
      }

The report is fetched ONCE and cached on the token object so phase 2
(holder distribution) can read the same payload without a second HTTP call.

PAPER-MODE / T+0 behaviour: brand-new tokens are frequently not yet indexed
by RugCheck (404, empty, or missing authority/LP fields). In that case we
return ``passed=None`` with ``data["needs_retry"]=True`` — we never block,
sleep, or crash. The forward tracker re-runs this phase at the +60s check.
"""
from __future__ import annotations

import logging
from typing import Any, Optional

from core.http import APIError, HTTPClient
from core.ratelimit import RateLimiter
from filters.types import PhaseResult

logger = logging.getLogger(__name__)

# Conservative limiter for the free public RugCheck API (~120 req/min).
# Tune down if RugCheck publishes a stricter limit.
_RUGCHECK_LIMITER = RateLimiter(rate=2, per_seconds=1.0)

# Sentinel for "key absent" vs. "key present but null" (revoked authority is
# legitimately null, so we cannot use None to mean "missing").
_UNSET: Any = object()
_CACHE_ATTR = "_rugcheck_report"


async def fetch_rugcheck_report(token: Any, http: HTTPClient, cfg: Any) -> Optional[dict]:
    """Fetch & cache the RugCheck report for ``token`` (once per token).

    Returns the parsed dict, or ``None`` if RugCheck is unreachable / the
    token is not indexed. The result (including ``None``) is cached on the
    token so phase 2 reuses it. If phase 1 is cancelled mid-fetch (timeout),
    the cache is never set and phase 2 will fetch independently.
    """
    cached = getattr(token, _CACHE_ATTR, _UNSET)
    if cached is not _UNSET:
        return cached

    url = f"{cfg.rugcheck_base_url.rstrip('/')}/tokens/{token.mint}/report"
    report: Optional[dict] = None
    try:
        resp = await http.get_json(url, limiter=_RUGCHECK_LIMITER)
        if isinstance(resp, dict):
            report = resp
        else:
            logger.warning("RugCheck report for %s was not a JSON object", token.mint)
    except APIError as exc:
        # 404 / 400 / 5xx-after-retries → token not indexed or API down.
        logger.warning("RugCheck report unavailable for %s: %s", token.mint, exc)
        report = None

    # Cache even a None result so phase 2 doesn't re-fetch a known miss.
    try:
        setattr(token, _CACHE_ATTR, report)
    except (AttributeError, TypeError):
        pass  # frozen/__slots__ token — caching simply skipped
    return report


async def check(token: Any, http: HTTPClient, cfg: Any) -> PhaseResult:
    report = await fetch_rugcheck_report(token, http, cfg)

    if not isinstance(report, dict) or not report.get("mint"):
        return PhaseResult(
            phase=1,
            passed=None,
            reason="unindexed/incomplete - retry pending",
            data={"needs_retry": True},
        )

    mint_auth = _authority(report, "mintAuthority")
    freeze_auth = _authority(report, "freezeAuthority")
    lp_pct = _lp_locked_pct(report, getattr(token, "pair_address", None))
    danger = _danger_risks(report)

    # Extracted values recorded for later analysis regardless of verdict.
    data: dict = {
        "mint_authority_revoked": None if mint_auth is _UNSET else (mint_auth is None),
        "freeze_authority_revoked": None if freeze_auth is _UNSET else (freeze_auth is None),
        "lp_locked_pct": lp_pct,
        "danger_risks": danger,
        "score": report.get("score"),
        # --- Recorded-only signals (never gate) for edge analysis ----------
        "score_normalised": _num(report.get("score_normalised")),
        "rugged_flag": 1 if report.get("rugged") is True else 0,
        "risk_count": len(report.get("risks") or []),
        "graph_insiders": 1 if report.get("graphInsidersDetected") else 0,
        "creator_tokens_count": _creator_token_count(report),
        "creator_balance": _num(report.get("creatorBalance")),
    }

    # --- Affirmative violations (KNOWN bad → passed=False) -----------------
    violations: list[str] = []
    if mint_auth is not _UNSET and mint_auth is not None:
        violations.append("mint authority not revoked")
    if freeze_auth is not _UNSET and freeze_auth is not None:
        violations.append("freeze authority not revoked")
    if danger:
        violations.append("top risk flags: " + ", ".join(danger))
    if lp_pct is not None and lp_pct < cfg.min_lp_locked_pct:
        violations.append(f"LP locked {lp_pct:.1f}% < {cfg.min_lp_locked_pct:.0f}%")

    if violations:
        # A known violation wins even if some other field is missing — we
        # KNOW the token is bad.
        return PhaseResult(phase=1, passed=False, reason="; ".join(violations), data=data)

    # --- Incomplete data (could not determine → passed=None) ---------------
    if mint_auth is _UNSET or freeze_auth is _UNSET or lp_pct is None:
        data["needs_retry"] = True
        return PhaseResult(
            phase=1,
            passed=None,
            reason="unindexed/incomplete - retry pending",
            data=data,
        )

    # --- All conditions affirmatively met ----------------------------------
    return PhaseResult(
        phase=1,
        passed=True,
        reason=f"authorities revoked, LP locked {lp_pct:.1f}%, no danger flags",
        data=data,
    )


# ---------------------------------------------------------------------------
# Defensive parsing helpers (missing fields → _UNSET / None, never raise)
# ---------------------------------------------------------------------------

def _num(val: Any) -> Optional[float]:
    """Coerce to float, or None."""
    if val is None:
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _creator_token_count(report: dict) -> Optional[int]:
    """How many tokens this creator has deployed (serial-deployer signal)."""
    ct = report.get("creatorTokens")
    if isinstance(ct, list):
        return len(ct)
    return None


def _authority(report: dict, key: str) -> Any:
    """Read an authority field, preferring top-level then nested ``token``.

    Returns ``_UNSET`` if the key is absent everywhere (incomplete data),
    ``None`` if present-and-null (revoked — good), or the address string.
    """
    if key in report:
        return report[key]
    tok = report.get("token")
    if isinstance(tok, dict) and key in tok:
        return tok[key]
    return _UNSET


def _lp_locked_pct(report: dict, pair_address: Optional[str]) -> Optional[float]:
    """Burned/locked LP percentage for the token's pool.

    Prefers the market whose ``pubkey`` matches the token's DexScreener pair
    address; otherwise falls back to the highest lpLockedPct across all
    markets (best-case pool security). Returns None when no market exposes a
    usable lpLockedPct (treated as incomplete).
    """
    markets = report.get("markets")
    if not isinstance(markets, list) or not markets:
        return None

    best: Optional[float] = None
    for m in markets:
        if not isinstance(m, dict):
            continue
        lp = m.get("lp")
        if not isinstance(lp, dict):
            continue
        raw = lp.get("lpLockedPct")
        if raw is None:
            continue
        try:
            pct = float(raw)
        except (TypeError, ValueError):
            continue
        if pair_address and m.get("pubkey") == pair_address:
            return pct  # exact match to our traded pool — authoritative
        if best is None or pct > best:
            best = pct
    return best


def _danger_risks(report: dict) -> list[str]:
    """Names of risks RugCheck flags as 'danger' level or honeypot-like.

    Mint/freeze authority are checked separately, so this captures the
    *other* top risk flags (honeypots, transfer restrictions, etc.).
    """
    risks = report.get("risks")
    if not isinstance(risks, list):
        return []
    out: list[str] = []
    for r in risks:
        if not isinstance(r, dict):
            continue
        level = str(r.get("level", "")).lower()
        name = str(r.get("name", "")).lower()
        if level == "danger" or "honeypot" in name:
            out.append(r.get("name") or "unknown")
    return out
