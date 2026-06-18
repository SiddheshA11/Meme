"""Token deduplication: LRU-bounded in-memory cache seeded from the DB on startup.

A token that was already recorded in the DB before a restart is silently
dropped the first time it appears in a poll cycle — no re-processing.

The cache is bounded at ``_MAX_SIZE`` entries (oldest evicted first) so
long-running processes never grow without bound. At current scanner volume
(hundreds of tokens/day) the bound is never approached, but it prevents
a theoretical OOM if the scanner runs for months.
"""
from __future__ import annotations

import logging
from collections import OrderedDict
from typing import Optional

import aiosqlite

from core.config import settings

logger = logging.getLogger(__name__)

_MAX_SIZE = 50_000  # entries; ~2 MB at 44 bytes/mint


class Deduplicator:
    """Tracks which mints have already been queued for processing.

    Call ``await load_from_db()`` once at startup so restarts don't
    re-process tokens that are already in the tokens table.
    """

    def __init__(self, db_path: Optional[str] = None, max_size: int = _MAX_SIZE) -> None:
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._max_size = max_size
        self._db_path = db_path or settings.database_path

    async def load_from_db(self) -> None:
        """Seed the cache from the most recent tokens in the tokens table."""
        async with aiosqlite.connect(self._db_path) as db:
            cursor = await db.execute(
                f"SELECT mint FROM tokens ORDER BY rowid DESC LIMIT {self._max_size}"
            )
            rows = await cursor.fetchall()
        # Insert in chronological order so the newest are evicted last.
        for (mint,) in reversed(rows):
            self.mark_seen(mint)
        logger.info("Deduplicator: loaded %d known mints from DB", len(self._seen))

    def is_seen(self, mint: str) -> bool:
        """Return True if mint has already been queued / persisted."""
        return mint in self._seen

    def mark_seen(self, mint: str) -> None:
        """Record a mint as seen. Evicts the oldest entry if the cache is full."""
        self._seen[mint] = None
        if len(self._seen) > self._max_size:
            self._seen.popitem(last=False)

    @property
    def seen_count(self) -> int:
        return len(self._seen)
