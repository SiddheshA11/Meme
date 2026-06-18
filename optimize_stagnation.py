import asyncio
import sqlite3

async def run_analysis():
    conn = sqlite3.connect("scanner.db")
    conn.row_factory = sqlite3.Row
    c = conn.cursor()

    c.execute("SELECT mint FROM tokens")
    tokens = [r["mint"] for r in c.fetchall()]

    # We only care about tokens that have at least some early data
    # and we need to determine if they are winners (>50% max gain)
    
    token_data = []
    
    print("Loading data...")
    for mint in tokens:
        c.execute("SELECT interval_label, price_usd FROM price_snapshots WHERE token_mint = ? AND delisted = 0", (mint,))
        snaps = {r["interval_label"]: r["price_usd"] for r in c.fetchall() if r["price_usd"] is not None}
        
        t0_price = snaps.get("T0")
        if not t0_price or t0_price <= 0:
            continue
            
        max_gain = -100.0
        for interval, price in snaps.items():
            if interval == "T0": continue
            gain = ((price - t0_price) / t0_price) * 100
            if gain > max_gain:
                max_gain = gain
                
        is_winner = max_gain >= 50.0
        
        token_data.append({
            "mint": mint,
            "snaps": snaps,
            "t0_price": t0_price,
            "is_winner": is_winner
        })

    total = len(token_data)
    winners = sum(1 for t in token_data if t["is_winner"])
    losers = total - winners
    
    print(f"Total tokens: {total}")
    print(f"Total winners (>50% gain): {winners}")
    print(f"Total losers: {losers}")
    print("-" * 50)
    print(f"{'Time':<5} | {'GainReq':<8} | {'Losers Cut':<15} | {'Winners Cut':<15}")
    print("-" * 50)

    time_limits = ["1m", "5m", "15m", "30m", "1h"]
    gain_reqs = [0.0, 5.0, 10.0, 20.0]

    results = []

    for tl in time_limits:
        for gr in gain_reqs:
            winners_cut = 0
            losers_cut = 0
            
            for t in token_data:
                # To enforce "must gain X% within time T":
                # We check the highest price achieved UP TO time T.
                # Since intervals are discrete, we check the snapshot AT time T.
                # Actually, the user's rule is "if it hasn't gained X% BY time T, we exit".
                # We can approximate the highest gain by checking all snapshots <= T.
                # Intervals order: T0, 1m, 5m, 15m, 30m, 1h.
                order = ["T0", "1m", "5m", "15m", "30m", "1h"]
                tl_idx = order.index(tl)
                
                max_early_gain = -100.0
                for i in range(1, tl_idx + 1):
                    lbl = order[i]
                    p = t["snaps"].get(lbl)
                    if p:
                        g = ((p - t["t0_price"]) / t["t0_price"]) * 100
                        if g > max_early_gain:
                            max_early_gain = g
                            
                # If we don't have ANY data up to tl, we assume it didn't hit the gain.
                # Or maybe we just skip it. Let's say if max_early_gain is still -100, we treat it as 0
                # Wait, if we have NO data up to 15m, it might be dead/rugged. We will assume 0.
                if max_early_gain == -100.0:
                    max_early_gain = 0.0
                    
                if max_early_gain < gr:
                    if t["is_winner"]:
                        winners_cut += 1
                    else:
                        losers_cut += 1
                        
            w_cut_pct = (winners_cut / winners) * 100 if winners else 0
            l_cut_pct = (losers_cut / losers) * 100 if losers else 0
            
            results.append({
                "time": tl, "gain": gr,
                "w_cut": winners_cut, "w_pct": w_cut_pct,
                "l_cut": losers_cut, "l_pct": l_cut_pct
            })
            
            print(f"{tl:<5} | {gr:>5.1f}%   | {losers_cut:>5} ({l_cut_pct:>5.1f}%) | {winners_cut:>5} ({w_cut_pct:>5.1f}%)")

if __name__ == "__main__":
    asyncio.run(run_analysis())
