# Solana Token Paper-Trading Scanner

An async Python scanner that ingests newly-launched Solana tokens, runs them
through a series of filter phases (holder concentration, smart-money activity,
liquidity/market-cap ratio, rug checks), and **paper-trades** survivors by
taking forward price snapshots at fixed intervals. `analyze.py` then reports how
each filter phase performed.

> Paper-trading only — no real funds are ever moved.

## Project layout

```
.
├── core/            # config (pydantic-settings) and shared helpers
├── ingest/          # token discovery / data-source clients
├── filters/         # filter phases (holders, smart money, liquidity, rug)
├── tracking/        # forward-check scheduling & price snapshots
├── storage/         # SQLite schema + async (aiosqlite) data access
├── tests/           # smoke tests
├── main.py          # scanner entry point (init DB + scan loop)
├── analyze.py       # offline analysis / reporting
├── requirements.txt
├── .env.example     # documents every environment variable
└── README.md
```

## Requirements

- Python 3.11+

## Setup

```bash
# 1. create & activate a virtual environment
python3.11 -m venv .venv
source .venv/bin/activate

# 2. install dependencies
pip install -r requirements.txt

# 3. configure environment
cp .env.example .env
# then edit .env and fill in HELIUS_API_KEY, BIRDEYE_API_KEY, etc.
```

## Configuration

All configuration is loaded from environment variables (or a local `.env`
file) via `core/config.py`. No secrets are hardcoded. See `.env.example` for
the full list, including:

| Variable | Default | Meaning |
|---|---|---|
| `HELIUS_API_KEY` | — | Helius RPC / API key |
| `BIRDEYE_API_KEY` | — | Birdeye data API key |
| `RUGCHECK_BASE_URL` | `https://api.rugcheck.xyz/v1` | RugCheck API base URL |
| `TOP10_MAX_PCT` | `20` | Max % supply held by top 10 holders |
| `MIN_SMART_MONEY` | `3` | Min distinct smart-money wallets |
| `MIN_LIQ_MCAP_RATIO` | `0.10` | Min liquidity / market-cap ratio |
| `SMART_MONEY_MC_CEILING` | `100000` | Count smart money only below this mcap (USD) |
| `FORWARD_CHECK_INTERVALS` | `60,300,3600,86400` | Snapshot offsets in seconds (1m/5m/1h/24h) |
| `DATABASE_PATH` | `scanner.db` | SQLite file path |

## Running

```bash
# run the scanner (initializes the DB, then runs the scan loop)
python main.py

# print the analysis report
python analyze.py
```

## Testing

```bash
# with pytest
pytest tests/

# or standalone
python tests/test_db.py
```

## Database

SQLite, accessed asynchronously via `aiosqlite`. Schema is in
`storage/schema.sql` and applied by `storage.db.init_db()`:

- **tokens** — every mint observed (`mint`, `pair_address`, `first_seen_ts`, `source`)
- **phase_results** — outcome per filter phase (`token_mint`, `phase`, `passed`, `reason`, `raw_json`, `checked_ts`)
- **price_snapshots** — forward-check data (`token_mint`, `interval_label`, `price_usd`, `liquidity_usd`, `mcap_usd`, `snapshot_ts`)

Indexes are tuned for `analyze.py`'s queries (group-by-phase aggregation and
the tokens→snapshots join).
