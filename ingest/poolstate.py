"""Real-time pool reserve reader (Solana RPC) — closes the #1 paper→live gap.

The PoolQuoter previously priced synthetic fills from reserves captured at
DISCOVERY (1–5 min stale by the time we trade). On a pumping pool that makes the
paper fill materially better than reality. This module reads the pool's token-
vault balances from CURRENT chain state, so the slippage model runs on the pool
as it is *now*, and derives a live price from the reserve ratio.

DEX-agnostic by design
----------------------
Every constant-product AMM holds its two reserves in SPL token accounts (vaults).
The SPL ``amount`` field is a u64 LE at byte offset 64. We locate a pool's two
vaults ONCE (scan the pool struct for 32-byte pubkeys that resolve to token
accounts whose mint is the pool token or a known quote mint), cache them, then
read just those two accounts via a single ``getMultipleAccounts`` call thereafter.
Verified empirically: the decoded wSOL reserve of a live pumpswap pool matched our
captured ``reserve_usd`` to within ~0.2%.

Graceful degradation
---------------------
With no private RPC configured (``solana_rpc_url`` == public default) the reader is
inert — ``reserves()`` returns None and the PoolQuoter falls back to its existing
snapshot-based behaviour. Set ``SOLANA_RPC_URL`` to activate.
"""
from __future__ import annotations

import base64
import logging
import time
from dataclasses import dataclass
from typing import Any, Optional

from core.http import APIError, HTTPClient
from core.ratelimit import RateLimiter

logger = logging.getLogger(__name__)

# Throttle RPC calls to stay under the free-tier CU/s ceiling (Alchemy free ≈
# 330 CU/s; getAccountInfo/getMultipleAccounts ≈ tens of CU each). Without this
# the mark loop 429-storms. Shared across all readers (one key, one budget).
_RPC_LIMITER = RateLimiter(rate=10, per_seconds=1.0, start_full=False)

WSOL = "So11111111111111111111111111111111111111112"
USDC = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDT = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"
_TOKEN_PROGRAMS = frozenset({
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",   # SPL Token
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",   # Token-2022
})
# Quote-side mints, with their USD basis. wSOL is priced via the SOL oracle; the
# stablecoins are ~$1 so they need no oracle call.
_STABLE_QUOTES = {USDC: 1.0, USDT: 1.0}
_PUBLIC_RPC = "https://api.mainnet-beta.solana.com"

# DEXes where the two-vault ratio IS the spot price (constant-product / x*y=k)
# AND we've EMPIRICALLY verified the decode matches DexScreener (pumpswap within
# ~1-5%, meteora-damm-v2 within ~10%). Anything not listed falls back to snapshot
# pricing — strictly no worse than today. Add a DEX here only after confirming its
# vault decode against a live reference (some venues e.g. fluxbeam don't use a
# simple two-vault pair; CLMM venues like orca/raydium-clmm hold only active-range
# tokens so the ratio isn't the price; bonding curves have no vault pair at all).
_CONSTANT_PRODUCT_DEXES = frozenset({
    "pumpswap", "meteora-damm-v2",
})

_B58_ALPHABET = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def _b58encode(raw: bytes) -> str:
    """Minimal base58 (no external dep) — only encode is needed (bytes→pubkey)."""
    n = int.from_bytes(raw, "big")
    out = bytearray()
    while n:
        n, rem = divmod(n, 58)
        out.append(_B58_ALPHABET[rem])
    pad = len(raw) - len(raw.lstrip(b"\x00"))
    return ("1" * pad) + out[::-1].decode()


@dataclass
class PoolReserves:
    """Live reserves for a pool, decoded from chain state."""
    token_reserve: float       # whole tokens in the base vault
    quote_reserve_usd: float   # USD value of the quote vault (the tradeable depth)
    price_usd: float           # derived: quote_reserve_usd / token_reserve
    quote_mint: str
    fetched_ts: float


@dataclass
class _VaultMap:
    """Cached per-pool vault layout (addresses are fixed for a pool's lifetime)."""
    quote_vault: str
    base_vault: str
    quote_mint: str
    token_decimals: int


class PoolStateReader:
    """Reads live AMM reserves via getAccountInfo / getMultipleAccounts.

    Args:
        http: shared HTTPClient (retry/backoff/limiter aware).
        rpc_url: the Solana RPC endpoint (``settings.solana_rpc_url``).
        reserves_ttl_secs: cache a pool's decoded reserves this long (a few seconds
            — fresh enough for a 5s poll, avoids hammering on every mark of the same
            position within one cycle).
        sol_price_ttl_secs: refresh the SOL/USD oracle at most this often.
        sol_price_fallback: used if the oracle is unreachable (never blocks a quote).
    """

    def __init__(
        self,
        http: HTTPClient,
        rpc_url: str,
        *,
        reserves_ttl_secs: float = 3.0,
        sol_price_ttl_secs: float = 60.0,
        sol_price_fallback: float = 150.0,
        min_quote_usd: float = 50.0,
        jup_price_url: str = "https://lite-api.jup.ag/price/v3",
        api_key: str = "",
    ) -> None:
        self._http = http
        self._rpc_url = (rpc_url or "").strip()
        self._enabled = bool(self._rpc_url) and self._rpc_url.rstrip("/") != _PUBLIC_RPC
        self._reserves_ttl = float(reserves_ttl_secs)
        self._sol_ttl = float(sol_price_ttl_secs)
        self._sol_fallback = float(sol_price_fallback)
        self._min_quote_usd = float(min_quote_usd)
        api_key = (api_key or "").strip()
        self._jup_price_url = jup_price_url.replace("lite-api.jup.ag", "api.jup.ag") if api_key else jup_price_url
        self._jup_headers = {"x-api-key": api_key} if api_key else None
        self._vaults: dict[str, Optional[_VaultMap]] = {}   # pool_address -> map (None = undiscoverable)
        self._decimals: dict[str, int] = {}                 # mint -> decimals
        self._reserves_cache: dict[str, tuple[float, PoolReserves]] = {}
        self._sol_price: float = sol_price_fallback
        self._sol_price_ts: float = 0.0

    @property
    def enabled(self) -> bool:
        return self._enabled

    async def sol_price_usd(self) -> float:
        """Public accessor for the cached SOL/USD oracle (shared by jupsim)."""
        return await self._sol_price_usd()

    # ------------------------------------------------------------------ RPC
    async def _rpc(self, method: str, params: list) -> Any:
        body = {"id": 1, "jsonrpc": "2.0", "method": method, "params": params}
        resp = await self._http.post_json(self._rpc_url, json_body=body, limiter=_RPC_LIMITER)
        if isinstance(resp, dict) and resp.get("error"):
            raise APIError(self._rpc_url, 0, str(resp["error"]))
        return (resp or {}).get("result")

    async def _account_data(self, pubkey: str) -> Optional[bytes]:
        res = await self._rpc("getAccountInfo", [pubkey, {"encoding": "base64"}])
        val = (res or {}).get("value") if isinstance(res, dict) else None
        if not val:
            return None
        return base64.b64decode(val["data"][0])

    async def _multi_accounts(self, pubkeys: list[str]) -> list[Optional[dict]]:
        res = await self._rpc("getMultipleAccounts", [pubkeys, {"encoding": "base64"}])
        return (res or {}).get("value", []) if isinstance(res, dict) else []

    # ------------------------------------------------------------- SOL oracle
    async def _sol_price_usd(self) -> float:
        now = time.time()
        if now - self._sol_price_ts < self._sol_ttl:
            return self._sol_price
        try:
            data = await self._http.get_json(f"{self._jup_price_url}?ids={WSOL}",
                                             headers=self._jup_headers)
            # Jupiter price v3 schema: {<mint>: {"usdPrice": <float>, ...}}.
            entry = (data or {}).get(WSOL) or (data or {}).get("data", {}).get(WSOL) or {}
            px = float(entry.get("usdPrice") or entry.get("price") or 0.0)
            if px > 0:
                self._sol_price = px
                self._sol_price_ts = now
        except (APIError, KeyError, ValueError, TypeError) as exc:
            logger.debug("SOL price oracle miss (using %.2f): %s", self._sol_price, exc)
            self._sol_price_ts = now  # don't retry-storm; reuse last/fallback for the TTL
        return self._sol_price

    # ------------------------------------------------------------ decimals
    async def _token_decimals(self, mint: str) -> int:
        if mint in self._decimals:
            return self._decimals[mint]
        dec = 6  # pump.fun/meteora default; corrected below if the mint account reads
        try:
            raw = await self._account_data(mint)
            if raw and len(raw) >= 45:
                dec = raw[44]  # SPL mint: decimals is a u8 at offset 44
        except APIError as exc:
            logger.debug("decimals read miss %s (default %d): %s", mint[:8], dec, exc)
        self._decimals[mint] = dec
        return dec

    # ----------------------------------------------------- vault discovery
    @staticmethod
    def _is_token_account(acc: Optional[dict]) -> bool:
        return bool(acc) and acc.get("owner") in _TOKEN_PROGRAMS

    async def _discover_vaults(self, pool_address: str, token_mint: str) -> Optional[_VaultMap]:
        """One-time scan: find the pool's two reserve vaults. Cached forever."""
        raw = await self._account_data(pool_address)
        if not raw or len(raw) < 72:
            return None
        # Unique 32-byte windows = pubkey candidates referenced by the pool struct.
        seen: dict[str, int] = {}
        for off in range(0, len(raw) - 31):
            pk = _b58encode(raw[off:off + 32])
            seen.setdefault(pk, off)
        candidates = list(seen.keys())

        quote_vault = base_vault = None
        quote_mint = None
        # Batch in 30s (not 100s): a 100-account getMultipleAccounts is a heavy
        # single-call CU spike that trips the free-tier limit; smaller batches let
        # the rate limiter pace them. Discovery is one-time per pool (then cached).
        for i in range(0, len(candidates), 30):
            chunk = candidates[i:i + 30]
            try:
                accs = await self._multi_accounts(chunk)
            except APIError:
                continue
            for pk, acc in zip(chunk, accs):
                if not self._is_token_account(acc):
                    continue
                tdata = base64.b64decode(acc["data"][0])
                if len(tdata) < 72:
                    continue
                vmint = _b58encode(tdata[0:32])
                amount = int.from_bytes(tdata[64:72], "little")
                if amount <= 0:
                    continue
                if vmint == token_mint and base_vault is None:
                    base_vault = pk
                elif (vmint == WSOL or vmint in _STABLE_QUOTES) and quote_vault is None:
                    quote_vault, quote_mint = pk, vmint
        if not (quote_vault and base_vault and quote_mint):
            return None
        decimals = await self._token_decimals(token_mint)
        return _VaultMap(quote_vault, base_vault, quote_mint, decimals)

    # --------------------------------------------------------------- public
    async def reserves(
        self, pool_address: str, token_mint: str, dex: Optional[str] = None
    ) -> Optional[PoolReserves]:
        """Live (token_reserve, quote_reserve_usd, price) for a pool, or None.

        None means the reader is disabled, the DEX isn't constant-product (CLMM /
        bonding curve — vault ratio ≠ price), the pool/vaults can't be resolved, or
        a transient RPC error — in every case the caller falls back to snapshot
        pricing. Never raises; pricing must keep working when the RPC blips.
        """
        if not self._enabled or not pool_address:
            return None
        if dex is not None and dex not in _CONSTANT_PRODUCT_DEXES:
            return None
        cached = self._reserves_cache.get(pool_address)
        if cached and (time.time() - cached[0]) < self._reserves_ttl:
            return cached[1]
        try:
            vmap = self._vaults.get(pool_address, "miss")
            if vmap == "miss":
                vmap = await self._discover_vaults(pool_address, token_mint)
                self._vaults[pool_address] = vmap
            if vmap is None:
                return None
            accs = await self._multi_accounts([vmap.quote_vault, vmap.base_vault])
            if len(accs) != 2 or not all(self._is_token_account(a) for a in accs):
                return None
            qraw = base64.b64decode(accs[0]["data"][0])
            braw = base64.b64decode(accs[1]["data"][0])
            quote_native = int.from_bytes(qraw[64:72], "little")
            base_native = int.from_bytes(braw[64:72], "little")
            if quote_native <= 0 or base_native <= 0:
                return None
            # Quote → USD
            if vmap.quote_mint == WSOL:
                quote_usd = (quote_native / 1e9) * await self._sol_price_usd()
            else:  # USDC/USDT, 6 decimals, ~$1
                quote_usd = (quote_native / 1e6) * _STABLE_QUOTES.get(vmap.quote_mint, 1.0)
            # Drained/migrated pool: dust on the quote side makes the derived price
            # garbage and the pool isn't tradeable anyway. Reject → snapshot fallback.
            if quote_usd < self._min_quote_usd:
                return None
            token_whole = base_native / (10 ** vmap.token_decimals)
            if token_whole <= 0:
                return None
            price = quote_usd / token_whole
            pr = PoolReserves(
                token_reserve=token_whole, quote_reserve_usd=quote_usd,
                price_usd=price, quote_mint=vmap.quote_mint, fetched_ts=time.time(),
            )
            self._reserves_cache[pool_address] = (time.time(), pr)
            return pr
        except (APIError, KeyError, ValueError, TypeError, IndexError) as exc:
            logger.debug("live reserves miss %s: %s", pool_address[:8], exc)
            return None
