"""Pytest configuration: ensure the project root is on sys.path."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

# --- aiosqlite shutdown-hang workaround (test-only) -------------------------
# storage.db.get_db() caches one aiosqlite.Connection per path and never closes
# it. aiosqlite's connection worker thread is NON-daemon (aiosqlite 0.22), so
# once a test opens a cached connection the interpreter blocks forever in
# threading._shutdown waiting to join a worker thread that never gets a stop
# sentinel — pytest hangs at exit even though every test passes. Mark the worker
# thread as a daemon at construction (before it is started in Connection._connect)
# so the interpreter can exit cleanly. Test-only: by session end all awaited DB
# work is already committed, so abandoning an idle worker thread is harmless.
try:
    import aiosqlite.core as _aiocore

    _orig_conn_init = _aiocore.Connection.__init__

    def _daemon_conn_init(self, *args, **kwargs):
        _orig_conn_init(self, *args, **kwargs)
        try:
            self._thread.daemon = True
        except Exception:
            pass

    _aiocore.Connection.__init__ = _daemon_conn_init
except Exception:
    pass
