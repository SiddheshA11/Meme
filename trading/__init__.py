"""Live/shadow trading layer — turns scanner signals into managed positions.

Shadow mode (the only mode today) opens PAPER positions against real Jupiter
quotes: real routes, real price impact, no wallet and no transaction. It exists
to prove the end-to-end workflow and measure the sim-to-real gap before a single
real dollar is risked.
"""
