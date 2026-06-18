import asyncio
import sqlite3

async def main():
    conn = sqlite3.connect("scanner.db")
    conn.row_factory = sqlite3.Row
    c = conn.cursor()
    
    # Group tokens by hour to find "Active Hours" where the laptop was actually on
    c.execute("""
        SELECT strftime('%Y-%m-%d %H:00:00', datetime(first_seen_ts, 'unixepoch')) as hour_bucket,
               COUNT(*) as tokens_in_hour
        FROM tokens
        GROUP BY hour_bucket
    """)
    rows = c.fetchall()
    
    active_hours = len(rows)
    
    c.execute("""
        SELECT COUNT(DISTINCT token_mint) as count 
        FROM phase_results 
        WHERE phase=4 AND passed=1
    """)
    p4_count = c.fetchone()["count"]
    
    print(f"Total Active Hours (laptop on): {active_hours}")
    print(f"Total P4 Tokens: {p4_count}")
    
    if active_hours > 0:
        true_rate = p4_count / active_hours
        print(f"TRUE P4 Rate: {true_rate:.2f} tokens per ACTIVE hour")
        print(f"TRUE P4 Rate: {true_rate / 60:.2f} tokens per ACTIVE minute")

if __name__ == "__main__":
    asyncio.run(main())
