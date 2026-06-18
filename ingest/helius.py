"""On-chain signal source — free public endpoints, no API key required.

Migrated away from Helius (paid, monthly credits) to:

  Holder count   — Solscan public API  (GET, no key, ~300 req/min limit)
  Concentration  — Standard Solana mainnet RPC via cfg.solana_rpc_url
                   (getTokenLargestAccounts + getTokenSupply — standard methods,
                    available on any public Solana node, no key needed)

New tokens may not appear in Solscan immediately after migration from pump.fun;
in that case holder count returns None and the pipeline records passed=None
("no on-chain holder data") — the same graceful tri-state it used before.

External interface is unchanged: onchain_signals() and holder_count() keep the
same signatures so phase5_onchain.py and tracking/forward.py need no edits.

All functions are defensive: any HTTP/RPC error yields {} or None rather than
raising — on-chain enrichment must never break the waterfall.
"""
from __future__ import annotations

import logging
from typing import Any, Optional

from core.http import APIError, HTTPClient
from core.ratelimit import RateLimiter

logger = logging.getLogger(__name__)

_SOLSCAN_BASE = "https://public-api.solscan.io/token/holders"

# Solscan free tier: ~300 req/min documented; use 2/s to stay well under.
_SOLSCAN_LIMITER = RateLimiter(rate=2, per_seconds=1.0, start_full=False)

# Public Solana mainnet RPC is free but conservatively rate-limited.
_RPC_LIMITER = RateLimiter(rate=2, per_seconds=1.0, start_full=False)

_DEFAULT_RPC = "https://api.mainnet-beta.solana.com"


async def onchain_signals(http: HTTPClient, mint: str, cfg: Any) -> dict:
    """Return on-chain holder signals for ``mint``, or {} if unavailable.

    cfg.helius_enabled is checked by callers; this function always runs when
    called — it no longer needs a Helius key.
    """
    out: dict = {}

    holders = await _holder_count(http, mint)
    if holders is not None:
        out["onchain_holder_count"] = holders

    # Corrected (pool-excluded) concentration is more expensive (resolves each
    # large account's authority), so only run it for Solscan-indexed tokens —
    # real, surviving tokens, which is exactly the population worth analyzing.
    conc = await _concentration(http, mint, cfg, corrected=(holders is not None))
    out.update(conc)
    return out


async def holder_count(http: HTTPClient, mint: str, cfg: Any) -> Optional[int]:
    """Just the on-chain holder count (1 API call), or None if unavailable.

    Used by the forward tracker at each checkpoint so holder-growth velocity
    can be measured cheaply — one call instead of the full onchain_signals set.
    """
    return await _holder_count(http, mint)


async def _holder_count(http: HTTPClient, mint: str) -> Optional[int]:
    """Holder count via Solscan public API — free, no API key."""
    try:
        resp = await http.get_json(
            _SOLSCAN_BASE,
            params={"tokenAddress": mint, "limit": 1},
            limiter=_SOLSCAN_LIMITER,
        )
    except APIError as exc:
        logger.debug("Solscan holder count failed for %s…: %s", mint[:8], exc)
        return None
    if not isinstance(resp, dict):
        return None
    total = resp.get("total")
    try:
        n = int(total) if total is not None else None
    except (TypeError, ValueError):
        return None
    # 0 from Solscan means "not indexed yet" for brand-new tokens — return
    # None so callers record passed=None rather than a false "0 holders" read.
    return n if (n is not None and n > 0) else None


async def _rpc(http: HTTPClient, url: str, method: str, params: Any) -> Optional[dict]:
    body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    try:
        resp = await http.post_json(url, json_body=body, limiter=_RPC_LIMITER)
    except APIError as exc:
        logger.debug("Solana RPC %s failed: %s", method, exc)
        return None
    if not isinstance(resp, dict) or "result" not in resp:
        return None
    return resp


_SYSTEM_PROGRAM = "11111111111111111111111111111111"
_TOP_N = 15


async def _get_multiple_accounts(
    http: HTTPClient, url: str, pubkeys: list[str], parsed: bool
) -> Optional[list]:
    if not pubkeys:
        return []
    enc = {"encoding": "jsonParsed" if parsed else "base64"}
    resp = await _rpc(http, url, "getMultipleAccounts", [pubkeys, enc])
    if resp is None:
        return None
    val = resp.get("result", {}).get("value")
    return val if isinstance(val, list) else None


async def _concentration(
    http: HTTPClient, mint: str, cfg: Any, corrected: bool = False
) -> dict:
    """Top-10 / top-1 concentration from largest accounts ÷ total supply.

    The RAW (``onchain_top*_pct``) figures INCLUDE the AMM pool vault, which
    holds ~all supply in a fresh pool — so they sit near 100% for every token
    and carry no signal (confirmed: rugs 99.74% vs survivors 98.67%). When
    ``corrected`` is set we resolve each large account's authority and drop the
    pool vaults (authority owned by a program, not a system wallet), yielding the
    REAL holder concentration (``onchain_real_top*_pct``) — the figure the
    research says actually predicts rugs. Both are recorded for comparison.
    """
    rpc_url = getattr(cfg, "solana_rpc_url", _DEFAULT_RPC)
    supply = await _supply(http, rpc_url, mint)
    if not supply or supply <= 0:
        return {}
    resp = await _rpc(http, rpc_url, "getTokenLargestAccounts", [mint])
    if resp is None:
        return {}
    value = resp.get("result", {}).get("value")
    if not isinstance(value, list) or not value:
        return {}
    accts: list[tuple[str, float]] = []
    for a in value:
        if isinstance(a, dict):
            amt = _f(a.get("uiAmount"))
            addr = a.get("address")
            if amt is not None and addr:
                accts.append((addr, amt))
    accts.sort(key=lambda x: x[1], reverse=True)
    accts = accts[:_TOP_N]
    amounts = [amt for _, amt in accts]
    if not amounts:
        return {}
    out: dict = {
        "onchain_top1_pct": amounts[0] / supply * 100.0,        # pool-inclusive (raw)
        "onchain_top10_pct": sum(amounts[:10]) / supply * 100.0,
    }
    if not corrected:
        return out
    try:
        out.update(await _real_concentration(http, rpc_url, accts, supply))
    except Exception as exc:  # noqa: BLE001 — enrichment must never raise
        logger.debug("corrected concentration failed %s: %s", mint[:8], exc)
    return out


async def _real_concentration(
    http: HTTPClient, rpc_url: str, accts: list[tuple[str, float]], supply: float
) -> dict:
    """Concentration EXCLUDING pool vaults (authority is program-owned, not a wallet)."""
    token_accts = [addr for addr, _ in accts]
    parsed = await _get_multiple_accounts(http, rpc_url, token_accts, parsed=True)
    if not parsed:
        return {}
    # authority (the wallet/PDA that controls each token account)
    authorities: list[Optional[str]] = []
    for info in parsed:
        auth = None
        if isinstance(info, dict):
            auth = info.get("data", {}).get("parsed", {}).get("info", {}).get("owner")
        authorities.append(auth)
    # order-preserving dedup (getMultipleAccounts returns results positionally)
    seen: set[str] = set()
    uniq: list[str] = []
    for a in authorities:
        if a and a not in seen:
            seen.add(a)
            uniq.append(a)
    info = await _get_multiple_accounts(http, rpc_url, uniq, parsed=False)
    if info is None:
        return {}
    # A real holder's authority is a system-owned wallet; a pool vault's
    # authority is a program-derived account (owned by the AMM program).
    is_real: dict[str, bool] = {}
    for addr, acc in zip(uniq, info):
        prog = acc.get("owner") if isinstance(acc, dict) else None
        is_real[addr] = (prog == _SYSTEM_PROGRAM)
    real: list[float] = []
    pool = 0.0
    for (_addr, amt), auth in zip(accts, authorities):
        if auth and is_real.get(auth):
            real.append(amt)
        else:
            pool += amt
    real.sort(reverse=True)
    out = {"onchain_pool_pct": pool / supply * 100.0,
           "onchain_real_holders_in_top": len(real)}
    if real:
        out["onchain_real_top1_pct"] = real[0] / supply * 100.0
        out["onchain_real_top10_pct"] = sum(real[:10]) / supply * 100.0
    return out


async def _supply(http: HTTPClient, url: str, mint: str) -> Optional[float]:
    resp = await _rpc(http, url, "getTokenSupply", [mint])
    if resp is None:
        return None
    return _f(resp.get("result", {}).get("value", {}).get("uiAmount"))


def _f(v: Any) -> Optional[float]:
    if v is None:
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None
