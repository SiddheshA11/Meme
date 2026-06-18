PYTHON := .venv/bin/python

.PHONY: run analyze watch dashboard backtest strategy missed gateedge validate tradesim test stop logs db \
        daemon daemon-stop daemon-status backup

run:
	$(PYTHON) main.py

analyze:
	$(PYTHON) analyze.py

watch:
	$(PYTHON) analyze.py --watch

dashboard:
	$(PYTHON) dashboard.py

backtest:
	$(PYTHON) backtest.py

strategy:
	$(PYTHON) strategy.py

missed:
	$(PYTHON) missed.py

gateedge:
	$(PYTHON) gateedge.py

validate:
	$(PYTHON) validate.py

# Phase-0 gate: simulate the full scale-out + moonbag exit with slippage on
# every leg; tells us whether the "let it run" moonbag earns its place.
tradesim:
	$(PYTHON) tradesim.py

# Consistent online backup (WAL-safe) — guards the single-file SPOF.
backup:
	@mkdir -p backups
	@sqlite3 scanner.db ".backup 'backups/scanner-$(shell date +%Y%m%d-%H%M%S).db'" && \
	  echo "backed up → backups/scanner-$(shell date +%Y%m%d-%H%M%S).db"

test:
	$(PYTHON) -m pytest --tb=short -q

stop:
	pkill -INT -f "python main.py" || true

# --- Always-on supervised mode (free; caffeinate keeps the Mac awake) -------
# `make daemon` runs the scanner under a restart-on-crash supervisor, wrapped
# in caffeinate so the machine won't sleep, plus the dashboard. It first stops
# any running instance so you never get duplicates. Re-run it any time to apply
# .env / code changes. Logs: logs/scanner.log + logs/supervisor.log.
daemon: daemon-stop
	@mkdir -p logs
	@nohup caffeinate -i bash scripts/supervise.sh >/dev/null 2>&1 & echo "supervisor (caffeinated) started"
	@sleep 1
	@nohup $(PYTHON) dashboard.py >/dev/null 2>&1 & echo "dashboard started → http://localhost:8080"
	@echo "Scanner is now always-on. Stop with: make daemon-stop"

daemon-stop:
	@pkill -f "scripts/supervise.sh" 2>/dev/null || true
	@pkill -INT -f "$(PYTHON) main.py" 2>/dev/null || true
	@sleep 2
	@pkill -9 -f "main.py" 2>/dev/null || true
	@pkill -f "caffeinate -i bash scripts/supervise.sh" 2>/dev/null || true
	@pkill -f "dashboard.py" 2>/dev/null || true
	@echo "daemon stopped (scanner, supervisor, caffeinate, dashboard)"

daemon-status:
	@ps aux | grep -E "[s]upervise.sh|[Pp]ython.app.*(main|dashboard).py|[c]affeinate -i bash" | awk '{print "  running:", $$2, $$11, $$12, $$13}' || true
	@echo "--- last supervisor events ---"
	@tail -n 4 logs/supervisor.log 2>/dev/null || echo "  (no supervisor log yet)"

logs:
	tail -f logs/scanner.log

db:
	sqlite3 scanner.db
