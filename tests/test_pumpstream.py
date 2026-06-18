"""Tests for the pump.fun PumpPortal WebSocket stream ingest.

The live WS connection itself isn't mocked (brittle); we test the
message-handling logic — parsing, mode-specific gating, dedup, and the
throughput cap — which is where all the real behavior lives.
"""
from __future__ import annotations

import asyncio
import json

import pytest

from core.config import Settings
from core.ratelimit import RateLimiter
from ingest.dedup import Deduplicator
from ingest.pumpstream import PumpStream

_MINT = "6x2kvba3apQshvywEKWwWmUkuL1b24UiYuXgDTNTpump"
_MIGRATED = "7A33WnafhBKLc3sxJBFLWGVNm5uPEK4KAXQ2McP9pump"


def _cfg(mode: str = "migration", min_mcap_sol: float = 35.0,
         max_per_min: int = 100_000) -> Settings:
    return Settings(
        PUMP_STREAM_MODE=mode,
        PUMP_MIN_MCAP_SOL=min_mcap_sol,
        PUMP_MAX_PER_MIN=max_per_min,
    )


def _create_event(*, mint: str = _MINT, mcap_sol: float = 50.0, symbol: str = "$X") -> str:
    """A realistic create event matching the live PumpPortal schema."""
    return json.dumps({
        "signature": "sig111", "mint": mint, "traderPublicKey": "trader1",
        "txType": "create", "initialBuy": 3_520_918.7, "solAmount": 0.098,
        "bondingCurveKey": "bc_" + mint[:8],
        "vTokensInBondingCurve": 1_069_479_081.2,
        "vSolInBondingCurve": 30.09, "marketCapSol": mcap_sol,
        "name": "Test Token", "symbol": symbol,
        "uri": "https://ipfs.io/ipfs/x", "is_mayhem_mode": False, "pool": "pump",
    })


def _migration_event(*, mint: str = _MIGRATED) -> str:
    """A realistic migration event (minimal — just identifies the graduated mint)."""
    return json.dumps({
        "signature": "migsig1", "mint": mint, "txType": "migrate", "pool": "pump-amm",
    })


def _make_stream(cfg: Settings) -> tuple[PumpStream, asyncio.Queue, Deduplicator]:
    queue: asyncio.Queue = asyncio.Queue()
    dedup = Deduplicator(db_path=":memory:")  # never touches DB in these tests
    stream = PumpStream(queue, dedup, cfg)
    # Unthrottle by default unless a test wants to assert the cap.
    stream._throttle = RateLimiter(rate=100_000, per_seconds=1.0)
    return stream, queue, dedup


# ---------------------------------------------------------------------------
# Migration mode (the default / recommended firehose)
# ---------------------------------------------------------------------------

class TestMigrationMode:
    async def test_migration_event_is_queued(self) -> None:
        stream, queue, _ = _make_stream(_cfg(mode="migration"))
        await stream._handle_text(_migration_event())

        assert queue.qsize() == 1
        token = queue.get_nowait()
        assert token.mint == _MIGRATED
        assert token.source == "pumpfun-migration"
        assert stream.queued == 1

    async def test_migration_mode_ignores_create_frames(self) -> None:
        """In migration mode, new-token (create) frames must be ignored."""
        stream, queue, _ = _make_stream(_cfg(mode="migration"))
        await stream._handle_text(_create_event())

        assert queue.qsize() == 0
        assert stream.received == 0

    async def test_no_mcap_gate_in_migration_mode(self) -> None:
        """Migration tokens carry no marketCapSol; they must NOT be gated."""
        stream, queue, _ = _make_stream(_cfg(mode="migration", min_mcap_sol=999.0))
        await stream._handle_text(_migration_event())

        assert queue.qsize() == 1
        assert stream.gated == 0

    async def test_migration_dedup(self) -> None:
        stream, queue, dedup = _make_stream(_cfg(mode="migration"))
        await stream._handle_text(_migration_event())
        await stream._handle_text(_migration_event())  # same mint again

        assert queue.qsize() == 1
        assert dedup.is_seen(_MIGRATED)


# ---------------------------------------------------------------------------
# New-token mode (experimental, market-cap gated)
# ---------------------------------------------------------------------------

class TestNewMode:
    async def test_token_above_threshold_is_queued(self) -> None:
        stream, queue, _ = _make_stream(_cfg(mode="new", min_mcap_sol=35.0))
        await stream._handle_text(_create_event(mcap_sol=50.0))

        assert queue.qsize() == 1
        token = queue.get_nowait()
        assert token.mint == _MINT
        assert token.source == "pumpfun-new"
        assert stream.queued == 1 and stream.gated == 0

    async def test_token_below_threshold_is_gated_out(self) -> None:
        stream, queue, _ = _make_stream(_cfg(mode="new", min_mcap_sol=35.0))
        await stream._handle_text(_create_event(mcap_sol=28.0))  # dust

        assert queue.qsize() == 0
        assert stream.gated == 1 and stream.queued == 0

    async def test_new_mode_ignores_migration_frames(self) -> None:
        stream, queue, _ = _make_stream(_cfg(mode="new"))
        await stream._handle_text(_migration_event())

        assert queue.qsize() == 0
        assert stream.received == 0


# ---------------------------------------------------------------------------
# Mode-independent behavior
# ---------------------------------------------------------------------------

class TestRobustness:
    async def test_subscription_ack_ignored(self) -> None:
        stream, queue, _ = _make_stream(_cfg(mode="migration"))
        await stream._handle_text(json.dumps(
            {"message": "Subscribed to 'migration' events."}))
        assert queue.qsize() == 0 and stream.received == 0

    async def test_malformed_json_is_dropped(self) -> None:
        stream, queue, _ = _make_stream(_cfg(mode="migration"))
        await stream._handle_text("{not valid json")
        await stream._handle_text("null")
        await stream._handle_text("[]")
        assert queue.qsize() == 0

    async def test_already_known_mint_skipped(self) -> None:
        stream, queue, dedup = _make_stream(_cfg(mode="migration"))
        dedup.mark_seen(_MIGRATED)  # e.g. already seen via DexScreener poller
        await stream._handle_text(_migration_event())
        assert queue.qsize() == 0


class TestThroughputCap:
    async def test_throttle_acquired_per_queued_token(self) -> None:
        """The throughput cap's acquire() is awaited once per token queued."""
        stream, queue, _ = _make_stream(_cfg(mode="new", min_mcap_sol=35.0))
        calls = 0

        class _CountingLimiter:
            async def acquire(self) -> None:
                nonlocal calls
                calls += 1

        stream._throttle = _CountingLimiter()
        await stream._handle_text(_create_event(mint=_MINT, mcap_sol=50.0))
        await stream._handle_text(_create_event(mint="Dust11111pump", mcap_sol=10.0))  # gated

        assert calls == 1          # only the queued token cost a slot
        assert queue.qsize() == 1


class TestParseEvent:
    def test_parse_migration_extracts_mint(self) -> None:
        stream, _, _ = _make_stream(_cfg(mode="migration"))
        token = stream._parse_event(json.loads(_migration_event()))
        assert token is not None
        assert token.mint == _MIGRATED
        assert token.source == "pumpfun-migration"
        assert token.liquidity_usd is None and token.mcap_usd is None

    def test_parse_missing_mint_returns_none(self) -> None:
        stream, _, _ = _make_stream(_cfg(mode="migration"))
        assert stream._parse_event({"txType": "migrate"}) is None


class TestConfigValidation:
    def test_invalid_mode_rejected(self) -> None:
        with pytest.raises(ValueError):
            Settings(PUMP_STREAM_MODE="bogus")
