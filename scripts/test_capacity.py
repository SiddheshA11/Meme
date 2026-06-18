import asyncio
import sqlite3
from datetime import datetime

async def main():
    conn = sqlite3.connect("scanner.db")
    conn.row_factory = sqlite3.Row
    c = conn.cursor()
    
    c.execute("SELECT MIN(first_seen_ts) as min_ts, MAX(first_seen_ts) as max_ts FROM tokens")
    row = c.fetchone()
    
    min_ts = row["min_ts"]
    max_ts = row["max_ts"]
    
    duration_secs = max_ts - min_ts
    days = duration_secs / 86400.0
    
    c.execute("""
        SELECT COUNT(DISTINCT token_mint) as count 
        FROM phase_results 
        WHERE phase=4 AND passed=1
    """)
    p4_count = c.fetchone()["count"]
    
    print(f"DB Timespan: {days:.2f} days")
    print(f"Total P4 Tokens: {p4_count}")
    print(f"P4 Rate: {p4_count / days:.2f} tokens per day")
    print(f"P4 Rate: {(p4_count / days) / 24:.2f} tokens per hour")

if __name__ == "__main__":
    asyncio.run(main())
