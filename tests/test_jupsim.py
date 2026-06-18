"""Jupiter executability gate (Tier 2) — stubbed quote/swap/simulate pipeline."""
import pytest

from trading.jupsim import JupiterSimulator, WSOL

_RPC = "https://solana-mainnet.g.alchemy.com/v2/key"


class _FakeHTTP:
    """Routes Jupiter quote/swap + RPC simulate to canned responses.

    ``sim_err`` is the value placed in the simulation result's ``err`` field
    (None = executable). ``quote_ok`` False simulates 'no route'.
    """
    def __init__(self, sim_err=None, quote_ok=True, swap_ok=True, sim_value=True):
        self.sim_err = sim_err
        self.quote_ok = quote_ok
        self.swap_ok = swap_ok
        self.sim_value = sim_value  # False → RPC returns value=None (fail-open)

    async def get_json(self, url, **kw):
        if "price/v3" in url:
            return {WSOL: {"usdPrice": 70.0}}
        if "quote" in url:
            return {"outAmount": "123456"} if self.quote_ok else {"error": "no route"}
        raise AssertionError(url)

    async def post_json(self, url, *, json_body=None, **kw):
        if json_body and json_body.get("method") == "simulateTransaction":
            return {"result": {"value": ({"err": self.sim_err, "logs": []}
                                         if self.sim_value else None)}}
        # /swap
        return {"swapTransaction": "BASE64TX"} if self.swap_ok else {}


def _sim(http, **kw):
    return JupiterSimulator(http, _RPC, signer_pubkey="Whale111", **kw)


def test_disabled_without_rpc():
    assert JupiterSimulator(None, "", signer_pubkey="W").enabled is False


def test_disabled_on_public_rpc():
    assert JupiterSimulator(None, "https://api.mainnet-beta.solana.com",
                            signer_pubkey="W").enabled is False


def test_disabled_without_signer():
    assert JupiterSimulator(None, _RPC, signer_pubkey="").enabled is False


def test_disabled_by_flag():
    assert _sim(None, enabled=False).enabled is False


@pytest.mark.asyncio
async def test_executable_true_when_sim_ok():
    assert await _sim(_FakeHTTP(sim_err=None)).executable("MINT", 15.0) is True


@pytest.mark.asyncio
async def test_executable_false_when_sim_errors():
    err = {"InstructionError": [4, {"Custom": 6001}]}
    assert await _sim(_FakeHTTP(sim_err=err)).executable("MINT", 15.0) is False


@pytest.mark.asyncio
async def test_no_route_returns_none():
    assert await _sim(_FakeHTTP(quote_ok=False)).executable("MINT", 15.0) is None


@pytest.mark.asyncio
async def test_swap_build_fail_returns_none():
    assert await _sim(_FakeHTTP(swap_ok=False)).executable("MINT", 15.0) is None


@pytest.mark.asyncio
async def test_rpc_value_none_fails_open():
    # simulate RPC error → value None → None (caller must NOT reject)
    assert await _sim(_FakeHTTP(sim_value=False)).executable("MINT", 15.0) is None


@pytest.mark.asyncio
async def test_disabled_returns_none():
    assert await _sim(_FakeHTTP(), enabled=False).executable("MINT", 15.0) is None
