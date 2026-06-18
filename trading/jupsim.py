"""Jupiter swap executability check via on-chain transaction simulation (Tier 2).

The shadow trader values Jupiter-routed fills from the `/quote` `outAmount`, which
reflects real routing + price impact but is only INDICATIVE — a token can quote
fine yet fail to actually execute (freeze authority, transfer hooks, sell-tax the
router doesn't model, or simply slippage exceeded at our tolerance). Empirically
~22% of recently-traded Jupiter tokens fail this way. Booking those as paper fills
inflates the benchmark with trades that could never have happened live.

This module closes that gap WITHOUT a wallet or any funds: it builds the real
Jupiter swap transaction and runs it through `simulateTransaction` against current
chain state, using a known SOL-rich address as the read-only signer (simulation
never signs or sends — it only reads what WOULD happen). If the simulated swap
errors, the entry is rejected as un-executable.

Scope (honest): this gates EXECUTABILITY at our slippage tolerance. It does not
model MEV/sandwich ordering (sim runs against current state, no adversary) and it
does not extract the exact filled amount (that needs ATA derivation / a crypto
lib — a future refinement); the `/quote` outAmount, already routing-accurate, is
kept as the fill. Inert unless a private RPC + signer are configured.
"""
from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Optional
from urllib.parse import urlencode

from core.http import APIError, HTTPClient
from core.ratelimit import RateLimiter

logger = logging.getLogger(__name__)

WSOL = "So11111111111111111111111111111111111111112"
_PUBLIC_RPC = "https://api.mainnet-beta.solana.com"
# A consistently SOL-rich mainnet address used purely as the simulation signer.
# Read-only: we never construct a signature or submit — simulateTransaction just
# evaluates the swap against this account's (real) balances. Override via config.
_DEFAULT_SIGNER = "5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9"

# Conservative pacing: this runs only at entry (not per-mark), but the Jupiter
# keyless tier is already busy, so keep it gentle and degrade gracefully on 429.
_JUP_LIMITER = RateLimiter(rate=1, per_seconds=1.0, start_full=False)
_RPC_LIMITER = RateLimiter(rate=4, per_seconds=1.0, start_full=False)


class JupiterSimulator:
    """Simulates a Jupiter buy to decide whether it would actually execute."""

    def __init__(
        self,
        http: HTTPClient,
        rpc_url: str,
        *,
        signer_pubkey: str = _DEFAULT_SIGNER,
        slippage_bps: int = 100,
        sol_price_fn=None,
        api_key: str = "",
        quote_url: str = "https://lite-api.jup.ag/swap/v1/quote",
        swap_url: str = "https://lite-api.jup.ag/swap/v1/swap",
        jup_price_url: str = "https://lite-api.jup.ag/price/v3",
        enabled: bool = True,
    ) -> None:
        self._http = http
        self._rpc_url = (rpc_url or "").strip()
        self._signer = (signer_pubkey or "").strip()
        self._slippage_bps = int(slippage_bps)
        api_key = (api_key or "").strip()
        _k = (lambda u: u.replace("lite-api.jup.ag", "api.jup.ag")) if api_key else (lambda u: u)
        self._quote_url = _k(quote_url)
        self._swap_url = _k(swap_url)
        self._jup_price_url = _k(jup_price_url)
        self._jup_headers = {"x-api-key": api_key} if api_key else None
        self._sol_price_fn = sol_price_fn          # optional shared oracle
        self._sol_price = 71.0
        self._sol_price_ts = 0.0
        self._enabled = bool(enabled) and bool(self._signer) \
            and bool(self._rpc_url) and self._rpc_url.rstrip("/") != _PUBLIC_RPC

    @property
    def enabled(self) -> bool:
        return self._enabled

    async def _retry(self, coro_fn, tries: int = 3):
        """Run a Jupiter/RPC call, retrying APIError (chiefly the keyless-tier 429s
        that the daemon's mark loop provokes). The gate is bounded entry-time work,
        so a few seconds of backoff to get a real answer beats failing open."""
        for i in range(tries):
            try:
                return await coro_fn()
            except APIError:
                if i == tries - 1:
                    raise
                await asyncio.sleep(2.0 * (i + 1))

    async def _sol_price_usd(self) -> float:
        if self._sol_price_fn is not None:
            try:
                px = await self._sol_price_fn()
                if px and px > 0:
                    return px
            except Exception:  # noqa: BLE001 — oracle must never break the check
                pass
        now = time.time()
        if now - self._sol_price_ts < 60.0:
            return self._sol_price
        try:
            data = await self._http.get_json(f"{self._jup_price_url}?ids={WSOL}",
                                             headers=self._jup_headers)
            entry = (data or {}).get(WSOL) or {}
            px = float(entry.get("usdPrice") or 0.0)
            if px > 0:
                self._sol_price, self._sol_price_ts = px, now
        except (APIError, KeyError, ValueError, TypeError):
            self._sol_price_ts = now
        return self._sol_price

    async def executable(self, mint: str, usd: float) -> Optional[bool]:
        """True if a ~``usd`` Jupiter buy of ``mint`` simulates successfully, False
        if it errors (un-executable at our slippage), None if the check could not be
        performed (disabled / transient error) — in which case the caller should NOT
        reject (fail-open: never drop a trade over our own infra hiccup)."""
        if not self._enabled or usd <= 0:
            return None
        try:
            sol_price = await self._sol_price_usd()
            if sol_price <= 0:
                return None
            lamports = int(usd / sol_price * 1e9)
            if lamports <= 0:
                return None

            params = urlencode({
                "inputMint": WSOL, "outputMint": mint,
                "amount": lamports, "slippageBps": self._slippage_bps,
            })
            quote = await self._retry(lambda: self._http.get_json(
                f"{self._quote_url}?{params}", limiter=_JUP_LIMITER, headers=self._jup_headers))
            if not isinstance(quote, dict) or "outAmount" not in quote:
                return None  # no route right now — let the normal path handle it

            swap = await self._retry(lambda: self._http.post_json(
                self._swap_url, limiter=_JUP_LIMITER, headers=self._jup_headers,
                json_body={"quoteResponse": quote, "userPublicKey": self._signer,
                           "wrapAndUnwrapSol": True}))
            tx = (swap or {}).get("swapTransaction") if isinstance(swap, dict) else None
            if not tx:
                return None

            sim = await self._retry(lambda: self._http.post_json(
                self._rpc_url, limiter=_RPC_LIMITER,
                json_body={"id": 1, "jsonrpc": "2.0", "method": "simulateTransaction",
                           "params": [tx, {"sigVerify": False, "replaceRecentBlockhash": True,
                                           "encoding": "base64"}]}))
            value = (sim or {}).get("result", {}).get("value") if isinstance(sim, dict) else None
            if value is None:
                return None  # RPC error / couldn't simulate → fail-open
            return value.get("err") is None
        except APIError as exc:
            logger.debug("jupsim executability check transient error %s: %s", mint[:8], exc)
            return None
