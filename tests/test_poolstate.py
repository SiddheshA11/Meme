"""Live pool-reserve reader — decode correctness + graceful degradation.

The RPC is stubbed: a fake HTTP client maps pubkey→synthetic account so we can
exercise the vault-discovery + reserve-decode path deterministically, without a
network. Verifies the same arithmetic validated live against DexScreener.
"""
import base64
import struct

import pytest

from ingest import poolstate
from ingest.poolstate import PoolStateReader, WSOL, _b58encode

_TOKEN_PROG = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"

# ---- base58 ---------------------------------------------------------------
_B58 = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def _b58decode(s: str) -> bytes:
    n = 0
    for ch in s:
        n = n * 58 + _B58.index(ch.encode())
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big") if n else b""
    pad = len(s) - len(s.lstrip("1"))
    return b"\x00" * pad + raw


def test_b58_known_vectors():
    assert _b58encode(b"\x00" * 32) == "1" * 32
    # round-trips with our decoder helper
    raw = bytes(range(32))
    assert _b58decode(_b58encode(raw)) == raw


def test_b58_wsol_roundtrips():
    assert _b58encode(_b58decode(WSOL)) == WSOL


# ---- graceful degradation -------------------------------------------------
def test_disabled_on_public_rpc():
    r = PoolStateReader(http=None, rpc_url="https://api.mainnet-beta.solana.com")
    assert r.enabled is False


def test_disabled_on_empty_rpc():
    assert PoolStateReader(http=None, rpc_url="").enabled is False


@pytest.mark.asyncio
async def test_reserves_none_when_disabled():
    r = PoolStateReader(http=None, rpc_url="")
    assert await r.reserves("PoolAddr", "MintAddr") is None


@pytest.mark.asyncio
async def test_reserves_none_for_clmm_dex():
    # Enabled reader but a CLMM dex → skip (vault ratio ≠ price), no RPC touched.
    r = PoolStateReader(http=object(), rpc_url="https://x.example/v2/key")
    assert await r.reserves("PoolAddr", "MintAddr", dex="orca") is None


# ---- full decode path with synthetic accounts -----------------------------
def _token_account(mint: str, amount: int) -> dict:
    """SPL token account: mint at [0:32], amount u64 LE at [64:72]."""
    raw = bytearray(165)
    raw[0:32] = _b58decode(mint)
    struct.pack_into("<Q", raw, 64, amount)
    return {"owner": _TOKEN_PROG, "data": [base64.b64encode(bytes(raw)).decode(), "base64"]}


def _mint_account(decimals: int) -> dict:
    raw = bytearray(82)
    raw[44] = decimals  # SPL mint: decimals u8 at offset 44
    return {"owner": _TOKEN_PROG, "data": [base64.b64encode(bytes(raw)).decode(), "base64"]}


class _FakeHTTP:
    """Routes RPC calls against an in-memory {pubkey: account} map."""

    def __init__(self, accounts: dict, sol_price: float = 71.0):
        self.accounts = accounts
        self.sol_price = sol_price

    async def post_json(self, url, *, json_body=None, **kw):
        method, params = json_body["method"], json_body["params"]
        if method == "getAccountInfo":
            return {"result": {"value": self.accounts.get(params[0])}}
        if method == "getMultipleAccounts":
            return {"result": {"value": [self.accounts.get(pk) for pk in params[0]]}}
        raise AssertionError(f"unexpected RPC {method}")

    async def get_json(self, url, **kw):
        return {WSOL: {"usdPrice": self.sol_price}}


@pytest.mark.asyncio
async def test_reserves_decode_and_price(monkeypatch):
    token = _b58encode(bytes([7] * 32))
    quote_vault_pk = _b58encode(bytes([1] * 32))
    base_vault_pk = _b58encode(bytes([2] * 32))
    pool_addr = _b58encode(bytes([9] * 32))

    # Pool struct: two vault pubkeys embedded back-to-back (+ padding).
    pool_data = b"\x00" * 8 + _b58decode(quote_vault_pk) + _b58decode(base_vault_pk) + b"\x00" * 16

    accounts = {
        pool_addr: {"owner": "pAMMpool", "data": [base64.b64encode(pool_data).decode(), "base64"]},
        quote_vault_pk: _token_account(WSOL, 100 * 10**9),    # 100 SOL
        base_vault_pk: _token_account(token, 50_000_000 * 10**6),  # 50M tokens, 6 dp
        token: _mint_account(6),
    }
    http = _FakeHTTP(accounts, sol_price=70.0)
    r = PoolStateReader(http, "https://x.example/v2/key")

    res = await r.reserves(pool_addr, token, dex="pumpswap")
    assert res is not None
    # quote: 100 SOL × $70 = $7000
    assert round(res.quote_reserve_usd, 2) == 7000.0
    assert round(res.token_reserve, 0) == 50_000_000
    # price = $7000 / 50M = $0.00014
    assert abs(res.price_usd - 7000 / 50_000_000) < 1e-12


@pytest.mark.asyncio
async def test_reserves_rejects_drained_pool():
    """Quote dust below the floor → None (price would be garbage / untradeable)."""
    token = _b58encode(bytes([7] * 32))
    qv = _b58encode(bytes([1] * 32)); bv = _b58encode(bytes([2] * 32))
    pool_addr = _b58encode(bytes([9] * 32))
    pool_data = b"\x00" * 8 + _b58decode(qv) + _b58decode(bv) + b"\x00" * 16
    accounts = {
        pool_addr: {"owner": "p", "data": [base64.b64encode(pool_data).decode(), "base64"]},
        qv: _token_account(WSOL, 100),                 # ~0.0000001 SOL → ~$0
        bv: _token_account(token, 50_000_000 * 10**6),
        token: _mint_account(6),
    }
    r = PoolStateReader(_FakeHTTP(accounts), "https://x.example/v2/key", min_quote_usd=50.0)
    assert await r.reserves(pool_addr, token, dex="pumpswap") is None
