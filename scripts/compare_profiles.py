import asyncio
from trading.plan import ScaleOutPlan
from tradesim import report

async def main():
    print("\n" + "="*80)
    print("PROFILE A: THE CURRENT BASELINE")
    print("="*80)
    plan_a = ScaleOutPlan(
        stop_loss_pct=30.0,
        ladder=[(50.0, 0.5), (100.0, 0.25)],
        moonbag=True,
        moonbag_trail_pct=40.0,
        moonbag_max_secs=3600,
        stagnation_max_secs=1800 # 30 mins
    )
    await report("p4", 10.0, "30m", plan_a)

    print("\n" + "="*80)
    print("PROFILE B: THE AGGRESSIVE SCALPER")
    print("="*80)
    plan_b = ScaleOutPlan(
        stop_loss_pct=15.0,
        ladder=[(20.0, 0.5), (40.0, 0.5)],
        moonbag=False,
        moonbag_trail_pct=0.0,
        moonbag_max_secs=0,
        stagnation_max_secs=300 # 5 mins
    )
    await report("p4", 20.0, "5m", plan_b)

    print("\n" + "="*80)
    print("PROFILE C: THE MOONBAG HUNTER (HYBRID)")
    print("="*80)
    plan_c = ScaleOutPlan(
        stop_loss_pct=20.0,
        ladder=[(25.0, 0.5)], # Secures free ride
        moonbag=True,
        moonbag_trail_pct=40.0,
        moonbag_max_secs=3600,
        stagnation_max_secs=900 # 15 mins
    )
    await report("p4", 15.0, "15m", plan_c)

if __name__ == "__main__":
    asyncio.run(main())
