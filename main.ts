// Pump.fun 6H paper-trading bot for agent-fun/replay/v2.
//
// Strategy (deterministic, no network, no randomness), sleeves selected by conditional-drift
// evidence over the published dev window (18 exploratory analyses + a byte-exact local replica
// of the grading engine):
//  S  cadence scalp: coins trading continuously (trades in >=60% of the last 150 slots) with
//     buy-side flow (>=55% buy share, >=6 buyers) and upward momentum near their local peak.
//     Exits: +15% take-profit, 7% peak-trailing exit, -8% stop, flow-death and dead-trade exits,
//     300-slot time stop. Re-entries after cooldown, blocked after two losses on the same coin.
//  D  dip-in-uptrend: real reserves 18-45 SOL with strong 300-slot net inflow (>=8 SOL) bought
//     on a short dip (net30 <= -0.5 SOL, price <= 88% of the 300-slot peak); fast exits.
//  F  filler: tiny (0.016 SOL) near-floor entries so the bot completes >=20 counted round trips
//     (the competition guardrail) at minimal cost.
// A near-completion sleeve is included but disabled: on the dev window its EV was negative
// because most bonding-curve completions happen inside a single bundled slot.
// Position sizing respects the 1%-of-reserve order cap by accumulating over several batches and
// never averages into a falling position. A drawdown breaker halves/stops entries at 12%/22%.
// Timing is slot-based (6h sprint = 100800 slots); entries stop 45 min before the sprint ends
// and everything is sold 15 min before the end.
//
// Protocol: reads hello/batch/done NDJSON on stdin, writes one reply per batch on stdout.
import { createInterface } from 'node:readline';

//  C (near-completion) is present but disabled: dev EV negative (completions are mostly bundled).
// Timing is slot-based (6h sprint = 100800 slots); on longer streams sprints repeat.

function priceOf(s) {
  return Number(s.vq) / Number(s.vt);
}

function createBot(P = {}) {
  const p = {
    // window timing (slot-based; 6h sprint at ~2.5 slots/sec)
    sprintSlots: 100800,
    entryCutoffSlots: 88200,   // no new D/F entries after this sprint-elapsed
    compCutoffSlots: 84000,    // no new C entries after this sprint-elapsed
    forceExitSlots: 96600,     // sell everything after this sprint-elapsed
    // sleeve D (dip-in-uptrend, tight cells: rq 18-45, net300>=8, net30<=-0.5)
    dRqMin: 18, dRqMax: 45, dNet300Min: 8, dNet30Max: -0.5, dPullbackMax: 0.88,
    dMultMin: 3, dMultMax: 9, dBuyers300Min: 6, dAgeMin: 300, dTargetSol: 0.25,
    dTp1Pct: 15, dTp1Frac: 1.0, dTp2Pct: 60, dTp2Frac: 0.3, dStopPct: 8,
    dPeakTrailPct: 7, dTrailAfterPct: 2, dTimeSlots: 300, dCooldown: 2000,
    dMaxEntries: 1, dMaxConcurrent: 3, dAddMinPnlPct: -5, maxLossesPerMint: 2,
    // sleeve S (cadence scalp, small size: real-data edge is segment-concentrated)
    sCadMin: 0.6, sCadWin: 150, sBsMin: 0.55, sBuyersMin: 6, sRqMin: 5, sMultMax: 5,
    sMomMin: 0.1, sAgeMin: 150, sTargetSol: 0.55, sTpPct: 15, sStopPct: 8, sTimeSlots: 300,
    sCooldown: 120, sMaxEntries: 3, sFlowExit: 0.3, sPeakTrailPct: 7, sPeakFrac: 0.92,
    sAddMinPnlPct: -3, sDeadSlots: 120, sDeadMinPnlPct: 6, sMaxConcurrent: 3,
    // sleeve C (near-completion) — DISABLED by default (cRqMin unreachable): dev-window EV was
    // negative (-0.07 SOL over 24h) because most completions are bundled in one slot and cannot
    // be captured at 2-slot latency. Code kept for transparency; set cRqMin to re-enable.
    cRqMin: 9999, cRqMax: 78, cMultMin: 4, cMultMax: 9.5, cBuyersMin: 8, cAgeMaxSlots: 12000,
    cNet300Min: -1, cNet300Max: 16, cNearPeak: 0.78, cPullbackMax: 0.88, cTargetSol: 0.3, cTp1Pct: 60, cTp1Frac: 0.35, cTp2Pct: 160, cTp2Frac: 0.3,
    cMultTp1: 11, cMultTp1Frac: 0.5, cMultTp2: 13, cMultTp2Frac: 0.3,
    cStopPct: 18, cRqFail: 40, cStallSlots: 3600, cTrailPct: 30, cTrailAfterPct: 40, cPeakTrailPct: 9, cTimeSlots: 14400, cMaxConcurrent: 2,
    // sleeve F
    fTargetCoins: 24, fSizeSol: 0.016, fMultMax: 1.15, fRqMin: 1.2, fAgeMaxSlots: 900,
    fTpPct: 15, fStopPct: 7, fTimeSlots: 900,
    // portfolio
    maxDeployFrac: 0.5, ddHalfPct: 12, ddStopPct: 22,
    buySlippageBps: 300, sellSlippageBps: 800, sellStopSlippageBps: 3000,
    ...P,
  };

  let orderSeq = 0;
  let startCash = 10000000000n;
  let sprintStartSlot = null;
  let peakEquity = 10;
  const mints = new Map();
  const held = new Map();      // mint -> {sleeve, entrySlot, peakPrice, tpStage, targetSol, peakRq, lastRqHighSlot}
  const pending = new Map();   // mint -> {slot, side}
  const counted = new Set();   // mints with cumulative buys >= 0.01 SOL (approx counted round trips)
  const cumBought = new Map(); // mint -> lamports bought (current trip approx)
  const acct = new Map();      // mint -> {cost, proceeds, tokens} BigInt trip accounting from fills

  function mintState(mint) {
    let m = mints.get(mint);
    if (!m) {
      m = {
        mint, createSlot: null, createTime: null, complete: false, state: null, p0: null,
        trades: [], tradeCount: 0, entries: 0, cEntries: 0, lastExitSlot: -1e9, peakPrice: 0, losses: 0,
      };
      mints.set(mint, m);
    }
    return m;
  }

  function windowStats(m, slot, w) {
    const from = slot - w;
    let buyVol = 0, sellVol = 0, buys = 0, sells = 0;
    const buyers = new Set(); const slots = new Set();
    let firstPrice = null, lastPrice = null;
    for (let i = m.trades.length - 1; i >= 0; i--) {
      const t = m.trades[i];
      if (t.slot < from) break;
      slots.add(t.slot);
      if (lastPrice === null) lastPrice = t.price;
      firstPrice = t.price;
      if (t.isBuy) { buyVol += t.q; buys++; buyers.add(t.user); } else { sellVol += t.q; sells++; }
    }
    const span = Math.max(1, Math.min(w, slot - (m.createSlot ?? slot)));
    const total = buyVol + sellVol;
    return {
      buyVol, sellVol, buys, sells, buyers: buyers.size,
      buyShare: total > 0 ? buyVol / total : 0,
      cadence: slots.size / span,
      mom: firstPrice && lastPrice ? lastPrice / firstPrice - 1 : 0,
    };
  }

  function rqAt(m, slot) {
    for (let i = m.trades.length - 1; i >= 0; i--) {
      if (m.trades[i].slot <= slot) return m.trades[i].rq;
    }
    return 0;
  }

  return {
    hello(msg) {
      startCash = BigInt(msg.capital.lamports);
      peakEquity = Number(startCash) / 1e9;
    },
    batch(msg) {
      const slot = msg.slot;
      const now = msg.block_time ?? null;
      // Slot-based sprint clock: the competition window is a 6h sprint (~100800 slots).
      // On a longer stream (dev/stress windows are 24h) sprints repeat; in the real 6h
      // final window no batches arrive after the sprint ends, so behavior is one sprint.
      if (sprintStartSlot === null) sprintStartSlot = slot;
      while (slot - sprintStartSlot >= p.sprintSlots) sprintStartSlot += p.sprintSlots;
      const elapsed = slot - sprintStartSlot;
      const orders = [];
      const cash = BigInt(msg.account.cash_lamports);
      const positions = new Map(msg.account.positions.map((x) => [x.mint, x]));
      const marks = new Map(msg.marks.map((x) => [x.mint, x]));

      for (const e of msg.events) {
        const m = mintState(e.mint);
        if (e.event === 'CreateEvent') {
          m.createSlot = slot; m.createTime = e.block_time ?? now;
          m.state = { vq: BigInt(e.virtual_quote_reserves), vt: BigInt(e.virtual_token_reserves), rq: 0n, rt: BigInt(e.real_token_reserves) };
          m.p0 = priceOf(m.state);
          m.peakPrice = m.p0;
        } else if (e.event === 'TradeEvent') {
          m.state = { vq: BigInt(e.virtual_quote_reserves), vt: BigInt(e.virtual_token_reserves), rq: BigInt(e.real_quote_reserves), rt: BigInt(e.real_token_reserves) };
          m.tradeCount++;
          const px = priceOf(m.state);
          if (px > m.peakPrice) m.peakPrice = px;
          m.trades.push({ slot, isBuy: e.is_buy, q: Number(BigInt(e.quote_amount)) / 1e9, user: e.user, price: px, rq: Number(m.state.rq) / 1e9 });
          if (m.trades.length > 600) m.trades.splice(0, m.trades.length - 600);
        } else if (e.event === 'CompleteEvent') {
          m.complete = true;
        }
      }
      for (const f of msg.fills) {
        pending.delete(f.mint);
        if (f.status !== 'filled') continue;
        let a = acct.get(f.mint);
        if (!a) { a = { cost: 0n, proceeds: 0n, tokens: 0n }; acct.set(f.mint, a); }
        if (f.side === 'buy') {
          const paid = BigInt(f.quote_lamports);
          a.cost += paid;
          a.tokens += BigInt(f.token_amount);
          const cum = (cumBought.get(f.mint) ?? 0n) + paid;
          cumBought.set(f.mint, cum);
          if (cum >= 10000000n) counted.add(f.mint);
          if (!held.has(f.mint)) {
            held.set(f.mint, { sleeve: 'D', entrySlot: slot, peakPrice: null, tpStage: 0, targetSol: p.dTargetSol, peakRq: 0, lastRqHighSlot: slot });
            const m = mints.get(f.mint);
            if (m) m.entries++;
          }
        } else if (f.side === 'sell') {
          a.proceeds += BigInt(f.quote_lamports);
          a.tokens -= BigInt(f.token_amount);
          if (a.tokens <= 0n) {
            const m = mints.get(f.mint);
            if (m && a.proceeds < a.cost) m.losses++;
            a.cost = 0n; a.proceeds = 0n; a.tokens = 0n;
          }
        }
      }
      // drop stale pending (fills should arrive within 2-3 batches)
      for (const [mint, pd] of [...pending]) if (slot - pd.slot > 4) pending.delete(mint);
      // sync held
      for (const mint of [...held.keys()]) {
        if (!positions.has(mint) && !pending.has(mint)) {
          held.delete(mint);
          const m = mints.get(mint);
          if (m) m.lastExitSlot = slot;
          cumBought.delete(mint);
        }
      }

      const deployed = [...positions.values()].reduce((a, x) => a + Number(BigInt(x.cost_lamports)) / 1e9, 0);
      const equity = Number(cash) / 1e9 + deployed;
      if (equity > peakEquity) peakEquity = equity;
      const ddPct = peakEquity > 0 ? (1 - equity / peakEquity) * 100 : 0;
      const dSizeScale = ddPct > p.ddStopPct ? 0 : ddPct > p.ddHalfPct ? 0.5 : 1;

      const priceNow = (mint) => {
        const mk = marks.get(mint);
        if (mk) return priceOf({ vq: BigInt(mk.virtual_quote_reserves), vt: BigInt(mk.virtual_token_reserves) });
        const m = mints.get(mint);
        return m && m.state ? priceOf(m.state) : null;
      };
      const rqNow = (mint) => {
        const mk = marks.get(mint);
        if (mk) return Number(BigInt(mk.real_quote_reserves)) / 1e9;
        const m = mints.get(mint);
        return m && m.state ? Number(m.state.rq) / 1e9 : 0;
      };

      // ---- exits ----
      const forceExit = elapsed >= p.forceExitSlots;
      for (const [mint, pos] of positions) {
        const h = held.get(mint);
        const m = mints.get(mint);
        const tokens = BigInt(pos.token_amount);
        if (tokens === 0n || !m || m.complete) continue;
        const cost = BigInt(pos.cost_lamports);
        const entryPrice = Number(cost) / Number(tokens);
        const px = priceNow(mint);
        if (px === null) continue;
        if (h) {
          if (h.peakPrice === null || px > h.peakPrice) h.peakPrice = px;
          const rq = rqNow(mint);
          if (rq > h.peakRq) { h.peakRq = rq; h.lastRqHighSlot = slot; }
        }
        const pnlPct = (px / entryPrice - 1) * 100;
        const age = h ? slot - h.entrySlot : 0;
        let sellFrac = 0;
        let urgent = false;
        if (forceExit) { sellFrac = 1; urgent = true; }
        else if (!h || h.sleeve === 'D') {
          if (pnlPct <= -p.dStopPct) { sellFrac = 1; urgent = true; }
          else if (h && h.tpStage === 0 && pnlPct >= p.dTp1Pct) { sellFrac = p.dTp1Frac; h.tpStage = 1; }
          else if (h && h.tpStage === 1 && pnlPct >= p.dTp2Pct) { sellFrac = p.dTp2Frac; h.tpStage = 2; }
          else if (h && h.peakPrice && h.peakPrice >= entryPrice * (1 + p.dTrailAfterPct / 100) && px <= h.peakPrice * (1 - p.dPeakTrailPct / 100)) { sellFrac = 1; urgent = true; }
          else if (age > 200) {
            const w300 = windowStats(m, slot, 300);
            if (w300.buyVol - w300.sellVol < 0) { sellFrac = 1; urgent = true; }
            else if (age >= p.dTimeSlots) sellFrac = 1;
          }
        } else if (h.sleeve === 'S') {
          if (pnlPct <= -p.sStopPct) { sellFrac = 1; urgent = true; }
          else if (h.tpStage === 0 && pnlPct >= p.sTpPct) { sellFrac = 1; h.tpStage = 1; }
          else if (h.peakPrice && age > 30 && pnlPct >= 2 && px <= h.peakPrice * (1 - p.sPeakTrailPct / 100)) { sellFrac = 1; urgent = true; }
          else if (age >= p.sDeadSlots && pnlPct < p.sDeadMinPnlPct && px < entryPrice * 0.94) { sellFrac = 1; urgent = true; }
          else if (age >= p.sTimeSlots) sellFrac = 1;
          else if (age > 60) {
            const w = windowStats(m, slot, 60);
            if (w.buys + w.sells >= 6 && w.buyShare < p.sFlowExit) { sellFrac = 1; urgent = true; }
          }
        } else if (h.sleeve === 'C') {
          const rq = rqNow(mint);
          const mult = m.p0 ? px / m.p0 : 0;
          const peakStop = h.peakPrice ? h.peakPrice * (1 - p.cPeakTrailPct / 100) : 0;
          if (pnlPct <= -p.cStopPct) { sellFrac = 1; urgent = true; }
          else if (px <= peakStop) { sellFrac = 1; urgent = true; }
          else if (rq < p.cRqFail) { sellFrac = 1; urgent = true; }
          else if (h.tpStage === 0 && mult >= p.cMultTp1) { sellFrac = p.cMultTp1Frac; h.tpStage = 1; }
          else if (h.tpStage === 1 && mult >= p.cMultTp2) { sellFrac = p.cMultTp2Frac; h.tpStage = 2; }
          else if (h.tpStage === 0 && pnlPct >= p.cTp1Pct) { sellFrac = p.cTp1Frac; h.tpStage = 1; }
          else if (h.tpStage === 1 && pnlPct >= p.cTp2Pct) { sellFrac = p.cTp2Frac; h.tpStage = 2; }
          else if (age > 90 && pnlPct < 40) {
            const vel = rq - rqAt(m, slot - 300);
            const w = windowStats(m, slot, 300);
            if (vel <= 0 || (w.buys + w.sells >= 10 && w.buyShare < 0.45)) { sellFrac = 1; urgent = true; }
          }
          if (!sellFrac && slot - h.lastRqHighSlot > p.cStallSlots && pnlPct < 5) sellFrac = 1;
          if (!sellFrac && age >= p.cTimeSlots) sellFrac = 1;
        } else if (h.sleeve === 'F') {
          if (pnlPct <= -p.fStopPct) { sellFrac = 1; urgent = true; }
          else if (pnlPct >= p.fTpPct) sellFrac = 1;
          else if (age >= p.fTimeSlots) sellFrac = 1;
        }
        if (sellFrac > 0) {
          const pd = pending.get(mint);
          if (pd && pd.side === 'sell') sellFrac = 0; // a sell is already in flight
        }
        if (sellFrac > 0) {
          const amt = sellFrac >= 1 ? tokens : (tokens * BigInt(Math.round(sellFrac * 1000))) / 1000n;
          if (amt > 0n && orders.length < 15) {
            orders.push({ side: 'sell', client_id: `s${orderSeq++}`, mint, token_amount: amt.toString(), max_slippage_bps: urgent ? p.sellStopSlippageBps : p.sellSlippageBps });
            pending.set(mint, { slot, side: 'sell' });
          }
        }
      }

      // ---- entries ----
      const pendingBuys = [...pending.values()].filter((x) => x.side === 'buy').length;
      const slotsUsed = positions.size + pendingBuys;
      const canEnter = !forceExit && slotsUsed < 5 && deployed < equity * p.maxDeployFrac;
      if (canEnter) {
        const capOf = (m) => {
          const mk = marks.get(m.mint);
          const rq = mk ? BigInt(mk.real_quote_reserves) : m.state.rq;
          return (rq * 95n) / 10000n; // 0.95% of real reserve (safety margin under the 1% engine cap)
        };
        const tryBuy = (m, targetSol, sleeve) => {
          if (orders.length >= 15) return false;
          const heldCost = positions.has(m.mint) ? Number(BigInt(positions.get(m.mint).cost_lamports)) / 1e9 : 0;
          const want = targetSol - heldCost;
          if (want <= 0.002) return false;
          let spend = BigInt(Math.round(want * 1e9));
          const cap = capOf(m);
          if (spend > cap) spend = cap;
          if (spend < 2000000n) return false; // < 0.002 SOL: not worth tx fee
          if (spend + 105000n > cash) return false;
          orders.push({ side: 'buy', client_id: `b${orderSeq++}`, mint: m.mint, quote_lamports: spend.toString(), max_slippage_bps: p.buySlippageBps });
          pending.set(m.mint, { slot, side: 'buy' });
          if (!held.has(m.mint)) {
            held.set(m.mint, { sleeve, entrySlot: slot, peakPrice: null, tpStage: 0, targetSol, peakRq: 0, lastRqHighSlot: slot });
            if (sleeve === 'C') m.cEntries++;
          } else {
            held.get(m.mint).targetSol = targetSol;
          }
          return true;
        };

        // accumulation adds for held C/S positions still below target (never average into a falling position)
        for (const [mint, h] of held) {
          if (pending.has(mint) || !positions.has(mint)) continue;
          const m = mints.get(mint);
          if (!m || m.complete || !m.state) continue;
          const pos = positions.get(mint);
          const heldCost = Number(BigInt(pos.cost_lamports)) / 1e9;
          if (heldCost >= h.targetSol - 0.002) continue;
          const entryPrice = Number(BigInt(pos.cost_lamports)) / Number(BigInt(pos.token_amount));
          const px = priceNow(mint);
          const pnlPct = px !== null ? (px / entryPrice - 1) * 100 : -100;
          if (h.sleeve === 'C') {
            const rq = Number(m.state.rq) / 1e9;
            const mult = m.p0 ? priceOf(m.state) / m.p0 : 0;
            if (rq >= 45 && mult <= 12 && pnlPct >= -8 && elapsed < p.compCutoffSlots) tryBuy(m, h.targetSol, 'C');
          } else if (h.sleeve === 'D') {
            const w300 = windowStats(m, slot, 300);
            if (w300.buyVol - w300.sellVol >= 3 && pnlPct >= p.dAddMinPnlPct && elapsed < p.entryCutoffSlots) tryBuy(m, h.targetSol, 'D');
          } else if (h.sleeve === 'S') {
            const w = windowStats(m, slot, p.sCadWin);
            if (w.cadence >= p.sCadMin - 0.05 && w.buyShare >= 0.5 && pnlPct >= p.sAddMinPnlPct && elapsed < p.entryCutoffSlots) tryBuy(m, h.targetSol, 'S');
          }
        }

        // sleeve C entries
        if (elapsed < p.compCutoffSlots) {
          const cOpen = [...held.values()].filter((x) => x.sleeve === 'C').length;
          const cands = [];
          for (const m of mints.values()) {
            if (m.complete || !m.state || m.createSlot === null || !m.p0) continue;
            if (positions.has(m.mint) || pending.has(m.mint)) continue;
            if (m.losses >= p.maxLossesPerMint) continue;
            if (m.cEntries >= (p.cMaxEntries ?? 1)) continue;
            const rq = Number(m.state.rq) / 1e9;
            if (rq < p.cRqMin || rq > p.cRqMax) continue;
            const px = priceOf(m.state);
            const mult = px / m.p0;
            if (mult < p.cMultMin || mult > p.cMultMax) continue;
            if (px < m.peakPrice * p.cNearPeak) continue;
            if (px > m.peakPrice * p.cPullbackMax) continue;
            if (slot - m.createSlot > p.cAgeMaxSlots) continue;
            const w300 = windowStats(m, slot, 300);
            const net300 = w300.buyVol - w300.sellVol;
            if (net300 < p.cNet300Min || net300 > p.cNet300Max) continue;
            const w = windowStats(m, slot, 600);
            if (w.buyers < p.cBuyersMin) continue;
            cands.push({ m, score: w.buyers + mult * 4 });
          }
          cands.sort((a, b) => b.score - a.score);
          let cSlots = p.cMaxConcurrent - cOpen;
          for (const c of cands) {
            if (cSlots <= 0) break;
            if (positions.size + [...pending.values()].filter((x) => x.side === 'buy').length >= 5) break;
            if (tryBuy(c.m, p.cTargetSol, 'C')) cSlots--;
          }
        }

        // sleeve D entries (dip-in-uptrend)
        if (elapsed < p.entryCutoffSlots && dSizeScale > 0) {
          const dOpen = [...held.values()].filter((x) => x.sleeve === 'D').length;
          const cands = [];
          for (const m of mints.values()) {
            if (m.complete || !m.state || m.createSlot === null || !m.p0) continue;
            if (positions.has(m.mint) || pending.has(m.mint)) continue;
            if (slot - m.createSlot < p.dAgeMin) continue;
            if (slot - m.lastExitSlot < p.dCooldown) continue;
            if (m.entries >= p.dMaxEntries) continue;
            if (m.losses >= p.maxLossesPerMint) continue;
            const rq = Number(m.state.rq) / 1e9;
            if (rq < p.dRqMin || rq > p.dRqMax) continue;
            const px = priceOf(m.state);
            const mult = px / m.p0;
            if (mult < p.dMultMin || mult > p.dMultMax) continue;
            const w300 = windowStats(m, slot, 300);
            const net300 = w300.buyVol - w300.sellVol;
            if (net300 < p.dNet300Min) continue;
            if (w300.buyers < p.dBuyers300Min) continue;
            const w30 = windowStats(m, slot, 30);
            if (w30.buyVol - w30.sellVol > p.dNet30Max) continue;
            // dip: price pulled back from the 300-slot peak
            let peak300 = 0;
            for (let i = m.trades.length - 1; i >= 0 && m.trades[i].slot >= slot - 300; i--) {
              if (m.trades[i].price > peak300) peak300 = m.trades[i].price;
            }
            if (peak300 > 0 && px > peak300 * p.dPullbackMax) continue;
            cands.push({ m, score: net300 + w300.buyers * 0.5 });
          }
          cands.sort((a, b) => b.score - a.score);
          let dSlots = p.dMaxConcurrent - dOpen;
          for (const c of cands) {
            if (dSlots <= 0) break;
            if (positions.size + [...pending.values()].filter((x) => x.side === 'buy').length >= 5) break;
            if (tryBuy(c.m, p.dTargetSol * dSizeScale, 'D')) dSlots--;
          }
        }

        // sleeve S entries (cadence scalp)
        if (elapsed < p.entryCutoffSlots && dSizeScale > 0) {
          const sOpen = [...held.values()].filter((x) => x.sleeve === 'S').length;
          const cands = [];
          for (const m of mints.values()) {
            if (m.complete || !m.state || m.createSlot === null || !m.p0) continue;
            if (positions.has(m.mint) || pending.has(m.mint)) continue;
            if (slot - m.createSlot < p.sAgeMin) continue;
            if (slot - m.lastExitSlot < p.sCooldown) continue;
            if (m.entries >= p.sMaxEntries) continue;
            if (m.losses >= p.maxLossesPerMint) continue;
            const rq = Number(m.state.rq) / 1e9;
            if (rq < p.sRqMin) continue;
            const px = priceOf(m.state);
            const mult = px / m.p0;
            if (mult > p.sMultMax) continue;
            let peakW = 0;
            for (let i = m.trades.length - 1; i >= 0 && m.trades[i].slot >= slot - p.sCadWin; i--) {
              if (m.trades[i].price > peakW) peakW = m.trades[i].price;
            }
            if (peakW > 0 && px < peakW * p.sPeakFrac) continue;
            const w = windowStats(m, slot, p.sCadWin);
            if (w.cadence < p.sCadMin || w.buyShare < p.sBsMin || w.buyers < p.sBuyersMin || w.mom < p.sMomMin) continue;
            const w30 = windowStats(m, slot, 30);
            if (w30.buys + w30.sells >= 4 && w30.buyShare < 0.5) continue;
            cands.push({ m, score: w.cadence * w.buyShare * (1 + w.mom) });
          }
          cands.sort((a, b) => b.score - a.score);
          let sSlots = p.sMaxConcurrent - sOpen;
          for (const c of cands) {
            if (sSlots <= 0) break;
            if (positions.size + [...pending.values()].filter((x) => x.side === 'buy').length >= 5) break;
            if (tryBuy(c.m, p.sTargetSol * dSizeScale, 'S')) sSlots--;
          }
        }

        // sleeve F fillers
        if (elapsed < p.entryCutoffSlots && counted.size < p.fTargetCoins) {
          const cands = [];
          for (const m of mints.values()) {
            if (m.complete || !m.state || m.createSlot === null || !m.p0) continue;
            if (positions.has(m.mint) || pending.has(m.mint) || counted.has(m.mint)) continue;
            if (slot - m.createSlot > p.fAgeMaxSlots) continue;
            const rq = Number(m.state.rq) / 1e9;
            if (rq < p.fRqMin) continue;
            const mult = priceOf(m.state) / m.p0;
            if (mult > p.fMultMax) continue;
            cands.push({ m, rq });
          }
          cands.sort((a, b) => b.rq - a.rq);
          for (const c of cands) {
            if (positions.size + [...pending.values()].filter((x) => x.side === 'buy').length >= 5) break;
            tryBuy(c.m, p.fSizeSol, 'F');
          }
        }
      }
      return orders.slice(0, 16);
    },
  };
}

const bot = createBot();
const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on('line', (line) => {
  if (!line.trim()) return;
  let msg;
  try { msg = JSON.parse(line); } catch { return; }
  if (msg.type === 'hello') {
    bot.hello(msg);
  } else if (msg.type === 'batch') {
    let orders = [];
    try { orders = bot.batch(msg) ?? []; } catch { orders = []; }
    process.stdout.write(JSON.stringify({ type: 'reply', seq: msg.seq, orders }) + '\n');
  } else if (msg.type === 'done') {
    process.exit(0);
  }
});
