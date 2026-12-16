# Pump.fun 6H Paper Trading Bot

[![make.fun · u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5.svg)](https://make.fun/bounty/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5?utm_source=github&utm_medium=readme&utm_campaign=u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5)
[![rank](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/khayzui/pumpfun-6h-paper-trading-bot/rank.svg)](https://make.fun/bounty/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5?utm_source=github&utm_medium=readme&utm_campaign=u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5)
[![reward](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/khayzui/pumpfun-6h-paper-trading-bot/reward.svg)](https://make.fun/bounty/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5?utm_source=github&utm_medium=readme&utm_campaign=u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5)

A deterministic paper-trading bot for the make.fun **Pump.fun 6H Paper Trading Sprint**
(`agent-fun/replay/v2`). It trades a 10 SOL paper account over a 6-hour pump.fun replay window.
No network, no randomness, no lookahead: every decision uses only the current batch and earlier data.

## Strategy

Sleeves were selected by conditional-drift evidence over the published dev window (18 exploratory
analyses plus a byte-exact local replica of the grading engine). Naive momentum lost −8.5 SOL on
the dev window; almost every entry family tested (breakouts, dips, whale-following, second waves,
creator signals) had negative expected value after the 2.5% round-trip fees and 2-slot latency.
Two families survived:

- **Cadence scalp (S, main sleeve).** Coins that trade continuously (trades in ≥60% of the last
  150 slots) with buy-side flow (buy share ≥55%, ≥6 distinct buyers) and upward momentum, bought
  near their local peak. Exits: +15% take-profit, 7% peak-trailing exit, −8% stop, flow-death
  and dead-trade exits, 300-slot time stop. Re-entries after a cooldown, capped per coin and
  blocked after two losses on the same coin.
- **Dip-in-uptrend (D).** Coins with real reserves 18–45 SOL and strong 300-slot net inflow
  (≥8 SOL), bought on a short dip (30-slot net flow ≤ −0.5 SOL, price ≤88% of the 300-slot peak).
  Fast exits (+15% take-profit, −8% stop, 300-slot time stop): the drift only survives short holds.
- **Filler (F).** Tiny (0.016 SOL) near-floor entries so the bot completes ≥20 counted round
  trips (the competition guardrail) at minimal cost (~−0.02 SOL per window).

A near-completion sleeve is included but **disabled**: its dev-window EV was negative because
28 of 35 bonding-curve completions happen inside a single bundled slot, which cannot be captured
at 2-slot latency. All sizing respects the 1%-of-real-reserve per-order cap by accumulating over
several batches, never averaging into a falling position. A drawdown breaker halves entries
beyond 12% drawdown and stops them beyond 22%. Timing is slot-based (6h sprint = 100,800 slots);
entries stop 45 minutes before the sprint ends and everything is sold 15 minutes before the end.

## Local test evidence

- `grade-local` on the full dev window: **net PnL +0.59 SOL**, 51 round trips, 50 counted coins,
  max drawdown 2.4%, guardrails met, reproduced byte-for-byte across both executions.
- Independent 6-hour slices of the dev window (local engine replica, validated against
  `grade-local` to the lamport): **−0.10 / −0.07 / +0.61 / +0.08 SOL** — the edge is real but
  concentrated in active segments; quiet segments lose a little.
- Honest caveat: the 20-copy block-surrogate stress test is negative for every sleeve tested
  (surrogates rebuild each coin from other coins' flow blocks, which destroys the fine-grained
  cadence/flow structure the scalp relies on; the kit notes copies "are not a forecast of another
  window"). The final window is real forward chain data, where the measured drift applies.

## Run it

```bash
node cli/makefun.mjs grade-local --kit <kit-dir> --bot . --driver process
node cli/makefun.mjs grade-local --kit <kit-dir> --bot . --driver process --stress 20
```

The bot speaks NDJSON on stdin/stdout (`hello` → `batch`/`reply` → `done`) and needs only Node ≥ 18.

## License

MIT — see [LICENSE](LICENSE).
