import asyncio
import sqlite3

async def run_analysis():
    conn = sqlite3.connect("scanner.db")
    conn.row_factory = sqlite3.Row
    c = conn.cursor()

    print("Loading P4 tokens to test Confidence Scoring...")
    c.execute("""
        SELECT t.mint
        FROM tokens t
        JOIN phase_results pr ON pr.token_mint = t.mint
        WHERE pr.phase=4 AND pr.passed=1
    """)
    token_rows = c.fetchall()

    scored_tokens = []
    
    for r in token_rows:
        mint = r["mint"]
        c.execute("SELECT interval_label, price_usd, liquidity_usd, mcap_usd, delisted FROM price_snapshots WHERE token_mint = ?", (mint,))
        snaps = {row["interval_label"]: dict(row) for row in c.fetchall()}
        
        t0 = snaps.get("T0")
        if not t0 or t0["price_usd"] is None or t0["price_usd"] <= 0 or not t0["mcap_usd"]:
            continue
            
        t0_price = t0["price_usd"]
        t0_liq = t0["liquidity_usd"] or 0
        t0_mcap = t0["mcap_usd"]
        
        liq_ratio = t0_liq / t0_mcap if t0_mcap > 0 else 0
        # Basic confidence score based purely on Liquidity Safety
        score = liq_ratio * 100
        
        max_gain = -100.0
        
        for interval, snap in snaps.items():
            if interval == "T0": continue
            p = snap["price_usd"]
            if snap["delisted"] or p is None:
                continue
                
            gain = ((p - t0_price) / t0_price) * 100
            if gain > max_gain:
                max_gain = gain
                
        is_winner = max_gain >= 50.0
        
        scored_tokens.append({
            "mint": mint,
            "score": score,
            "is_winner": is_winner,
            "max_gain": max_gain
        })

    # Sort tokens by score descending
    scored_tokens.sort(key=lambda x: x["score"], reverse=True)
    
    total = len(scored_tokens)
    if total == 0:
        print("No valid tokens found.")
        return
        
    top_25 = scored_tokens[:int(total * 0.25)]
    bottom_25 = scored_tokens[int(total * 0.75):]
    middle_50 = scored_tokens[int(total * 0.25):int(total * 0.75)]
    
    def print_stats(name, subset):
        wins = sum(1 for t in subset if t["is_winner"])
        win_rate = (wins / len(subset)) * 100 if len(subset) > 0 else 0
        med_gain = sorted([t["max_gain"] for t in subset])[len(subset)//2] if subset else 0
        print(f"{name:<20} | N={len(subset):<4} | Win Rate: {win_rate:5.1f}% | Median Max Gain: {med_gain:6.1f}%")

    print("\n--- CONFIDENCE SCORE (Liquidity/MCap Ratio) ANALYSIS ---")
    print_stats("Top 25% Scores", top_25)
    print_stats("Middle 50% Scores", middle_50)
    print_stats("Bottom 25% Scores", bottom_25)

if __name__ == "__main__":
    asyncio.run(run_analysis())
