// Pump.fun Paper Sprint bot — deterministic survivor-dip trader for agent-fun/replay/v2.
// Protocol: hello, then batch messages (seq, slot, events, marks, fills, account);
// we answer every batch with one reply line echoing seq and carrying our orders.
// Strategy sketch:
//   * Track every mint's curve price, peak price, real SOL reserve and the
//     trade flow of the last ~150 slots.
//   * Chasing fresh momentum on pump.fun mostly buys other people's exits,
//     so instead buy survivors: coins that already pulled >= 22 SOL of real
//     reserve into the curve, now trade at 35-62% of their peak price, and
//     whose recent flow has turned buy-dominated with price stabilising.
//     Size is capped well under the harness order cap (1% of real reserve).
//   * Exit on a hard stop, a trailing stop once up nicely, a big take-profit,
//     a time stop, curve completion, or a clear flow flip against us.
//   * Separately, tiny 0.012 SOL round trips on liquid coins secure the
//     guardrail (round trips of >= 0.01 SOL on >= 20 distinct mints) cheaply,
//     so the main book can stay selective.
//   * An equity floor halts new risk long before the 50% drawdown guardrail.
// No randomness, no clock, no network: same batches in, same orders out.

import { createInterface } from "node:readline";

const LAMPORTS = 1_000_000_000;
const WINDOW_SLOTS = 150; // flow window, ~60 seconds of slots
const QUALIFY_TARGET = 24; // distinct round trips to bank (guardrail asks 20)
const QUALIFY_LAMPORTS = 12_000_000; // 0.012 SOL, just over the 0.01 minimum

interface FlowTick {
  slot: number;
  buySol: number;
  sellSol: number;
  user: string;
  price: number;
}

interface Coin {
  mint: string;
  createdSlot: number;
  lastSlot: number;
  price: number;
  firstPrice: number;
  peakPrice: number;
  realSol: number; // SOL in the real reserve
  trades: number;
  complete: boolean;
  ticks: FlowTick[];
  buySolWin: number;
  sellSolWin: number;
  entries: number;
  lastExitSlot: number;
}

interface PositionMeta {
  entrySlot: number;
  entryPrice: number;
  peakPrice: number;
  qualifying: boolean;
}

interface Pending {
  mint: string;
  side: string;
  slot: number;
  qualifying: boolean;
}

const coins = new Map<string, Coin>();
const metas = new Map<string, PositionMeta>();
const pending = new Map<string, Pending>();
const pendingMints = new Set<string>();
const boughtLamports = new Map<string, number>();
const roundTripped = new Set<string>();
let orderCounter = 0;
let firstSlot = -1;
let batchesSeen = 0;
let halted = false;

function priceOf(virtualSol: string, virtualToken: string): number {
  const vs = Number(virtualSol);
  const vt = Number(virtualToken);
  if (!(vs > 0) || !(vt > 0)) return 0;
  return vs / vt;
}

function coinFor(mint: string, slot: number): Coin {
  let c = coins.get(mint);
  if (!c) {
    c = {
      mint,
      createdSlot: slot,
      lastSlot: slot,
      price: 0,
      firstPrice: 0,
      peakPrice: 0,
      realSol: 0,
      trades: 0,
      complete: false,
      ticks: [],
      buySolWin: 0,
      sellSolWin: 0,
      entries: 0,
      lastExitSlot: -1_000_000,
    };
    coins.set(mint, c);
  }
  return c;
}

function pruneWindow(c: Coin, slot: number): void {
  const cutoff = slot - WINDOW_SLOTS;
  let drop = 0;
  while (drop < c.ticks.length && c.ticks[drop].slot < cutoff) {
    c.buySolWin -= c.ticks[drop].buySol;
    c.sellSolWin -= c.ticks[drop].sellSol;
    drop++;
  }
  if (drop > 0) c.ticks.splice(0, drop);
  if (c.buySolWin < 0) c.buySolWin = 0;
  if (c.sellSolWin < 0) c.sellSolWin = 0;
}

function onEvent(ev: any, batchSlot: number): void {
  const slot = typeof ev.slot === "number" ? ev.slot : batchSlot;
  if (ev.event === "CreateEvent") {
    const c = coinFor(ev.mint, slot);
    c.createdSlot = slot;
    c.lastSlot = slot;
    const p = priceOf(ev.virtual_sol_reserves ?? ev.virtual_quote_reserves, ev.virtual_token_reserves);
    if (p > 0) {
      c.price = p;
      if (c.firstPrice === 0) c.firstPrice = p;
    }
    return;
  }
  if (ev.event === "CompleteEvent") {
    const c = coins.get(ev.mint);
    if (c) {
      c.complete = true;
      c.lastSlot = slot;
    }
    return;
  }
  if (ev.event !== "TradeEvent") return;
  const c = coinFor(ev.mint, slot);
  c.lastSlot = slot;
  c.trades++;
  const p = priceOf(ev.virtual_sol_reserves, ev.virtual_token_reserves);
  if (p > 0) {
    c.price = p;
    if (c.firstPrice === 0) c.firstPrice = p;
    if (p > c.peakPrice) c.peakPrice = p;
  }
  c.realSol = Number(ev.real_sol_reserves ?? ev.real_quote_reserves ?? 0) / LAMPORTS;
  const sol = Number(ev.sol_amount ?? ev.quote_amount ?? 0) / LAMPORTS;
  pruneWindow(c, slot);
  const tick: FlowTick = {
    slot,
    buySol: ev.is_buy ? sol : 0,
    sellSol: ev.is_buy ? 0 : sol,
    user: String(ev.user ?? ""),
    price: c.price,
  };
  c.ticks.push(tick);
  c.buySolWin += tick.buySol;
  c.sellSolWin += tick.sellSol;
}

function onFill(fill: any): void {
  const p = pending.get(fill.client_id);
  if (p) {
    pending.delete(fill.client_id);
    pendingMints.delete(p.mint);
  }
  if (fill.status !== "filled") return;
  const mint = fill.mint;
  if (fill.side === "buy") {
    const quote = Number(fill.quote_lamports ?? 0);
    boughtLamports.set(mint, (boughtLamports.get(mint) ?? 0) + quote);
    const tokens = Number(fill.token_amount ?? 0);
    const c = coins.get(mint);
    if (c) c.entries++;
    metas.set(mint, {
      entrySlot: typeof fill.slot === "number" ? fill.slot : 0,
      entryPrice: tokens > 0 ? quote / tokens : (c?.price ?? 0),
      peakPrice: c?.price ?? 0,
      qualifying: p?.qualifying ?? false,
    });
  } else if (fill.side === "sell") {
    metas.delete(mint);
    const c = coins.get(mint);
    if (c) c.lastExitSlot = typeof fill.slot === "number" ? fill.slot : c.lastSlot;
    if ((boughtLamports.get(mint) ?? 0) >= 10_000_000) roundTripped.add(mint);
  }
}

function uniqueBuyers(c: Coin): number {
  const seen = new Set<string>();
  for (const t of c.ticks) if (t.buySol > 0 && t.user) seen.add(t.user);
  return seen.size;
}

function momentum(c: Coin, slot: number): number {
  // Price now versus the earliest tick still inside the window.
  for (const t of c.ticks) {
    if (t.price > 0 && slot - t.slot >= 40) return c.price / t.price;
  }
  return 1;
}

function decide(batch: any): any[] {
  const slot: number = batch.slot;
  if (firstSlot < 0) firstSlot = slot;
  batchesSeen++;
  for (const ev of batch.events ?? []) onEvent(ev, slot);
  for (const mark of batch.marks ?? []) {
    const c = coins.get(mark.mint);
    if (!c) continue;
    const p = priceOf(mark.virtual_quote_reserves, mark.virtual_token_reserves);
    if (p > 0) c.price = p;
    c.realSol = Number(mark.real_quote_reserves ?? 0) / LAMPORTS;
  }
  for (const fill of batch.fills ?? []) onFill(fill);

  const account = batch.account ?? { cash_lamports: "0", positions: [] };
  const cashSol = Number(account.cash_lamports ?? 0) / LAMPORTS;
  const positions: any[] = account.positions ?? [];
  const held = new Set<string>(positions.map((p) => p.mint));

  // Rough equity for the drawdown brake.
  let equity = cashSol;
  for (const pos of positions) {
    const c = coins.get(pos.mint);
    if (c && c.price > 0) equity += (Number(pos.token_amount) * c.price) / LAMPORTS;
    else equity += Number(pos.cost_lamports ?? 0) / LAMPORTS;
  }
  if (equity < 8.6) halted = true;

  const orders: any[] = [];
  const push = (order: any, qualifying: boolean) => {
    orderCounter++;
    order.client_id = `o${orderCounter}`;
    orders.push(order);
    pending.set(order.client_id, { mint: order.mint, side: order.side, slot, qualifying });
    pendingMints.add(order.mint);
  };

  // ---- exits -------------------------------------------------------------
  for (const pos of positions) {
    if (pendingMints.has(pos.mint) || orders.length >= 14) continue;
    const c = coins.get(pos.mint);
    const meta = metas.get(pos.mint);
    const tokens = String(pos.token_amount);
    if (Number(tokens) <= 0) continue;
    let sell = false;
    if (meta?.qualifying) sell = true; // bank the round trip at once
    else if (c?.complete) sell = true;
    else if (equity < 7.6) sell = true; // protect the drawdown guardrail
    else if (c && meta && c.price > 0 && meta.entryPrice > 0) {
      if (c.price > meta.peakPrice) meta.peakPrice = c.price;
      const pnl = c.price / meta.entryPrice - 1;
      const peakPnl = meta.peakPrice / meta.entryPrice - 1;
      const age = slot - meta.entrySlot;
      pruneWindow(c, slot);
      const flowFlip = c.sellSolWin > 0.4 && c.sellSolWin > c.buySolWin * 1.6;
      if (pnl <= -0.12) sell = true;
      else if (pnl >= 1.2) sell = true;
      else if (peakPnl >= 0.25 && c.price <= meta.peakPrice * 0.85) sell = true;
      else if (age > 1600 && pnl < 0.05) sell = true;
      else if (age > 3600) sell = true;
      else if (flowFlip && age > 50 && pnl > 0.05) sell = true;
    } else if (meta && slot - meta.entrySlot > 3200) sell = true;
    if (sell) {
      push({ side: "sell", mint: pos.mint, token_amount: tokens, max_slippage_bps: 2500 }, meta?.qualifying ?? false);
    }
  }

  const openCount = positions.length + [...pending.values()].filter((p) => p.side === "buy").length;

  // ---- strategy entries ----------------------------------------------------
  if (!halted && openCount < 5 && cashSol > 0.6) {
    const candidates: { c: Coin; score: number }[] = [];
    for (const c of coins.values()) {
      if (held.has(c.mint) || pendingMints.has(c.mint) || c.complete) continue;
      if (c.entries >= 1 || slot - c.lastExitSlot < 700) continue;
      const age = slot - c.createdSlot;
      if (age < 300 || age > 20000) continue;
      if (slot - c.lastSlot > 35) continue;
      // Survivor dip: a coin that already pulled real SOL into its curve,
      // now trading well under its peak, with flow turning back to buyers.
      if (c.realSol < 22 || c.realSol > 82) continue;
      if (c.trades < 30 || c.price <= 0 || c.firstPrice <= 0 || c.peakPrice <= 0) continue;
      const sinceBirth = c.price / c.firstPrice;
      if (sinceBirth < 3) continue;
      const offPeak = c.price / c.peakPrice;
      if (offPeak < 0.35 || offPeak > 0.62) continue;
      pruneWindow(c, slot);
      const flow = c.buySolWin + c.sellSolWin;
      if (c.buySolWin < 2.0 || flow <= 0) continue;
      const buyShare = c.buySolWin / flow;
      if (buyShare < 0.68) continue;
      const mom = momentum(c, slot);
      if (mom < 1.0 || mom > 1.3) continue;
      const buyers = uniqueBuyers(c);
      if (buyers < 6) continue;
      const score = buyShare * Math.log1p(c.buySolWin) * (1 - offPeak) * Math.log1p(buyers);
      candidates.push({ c, score });
    }
    candidates.sort((a, b) => b.score - a.score || (a.c.mint < b.c.mint ? -1 : 1));
    let slotsFree = 5 - openCount;
    for (const { c } of candidates) {
      if (slotsFree <= 0 || orders.length >= 14) break;
      const sizeSol = Math.min(0.45, 0.0085 * c.realSol, cashSol * 0.1);
      if (sizeSol < 0.05) continue;
      push(
        {
          side: "buy",
          mint: c.mint,
          quote_lamports: String(Math.floor(sizeSol * LAMPORTS)),
          max_slippage_bps: 2000,
        },
        false,
      );
      slotsFree--;
    }
  }

  // ---- qualifying round trips ---------------------------------------------
  const qualifyingOpen = [...pending.values()].filter((p) => p.qualifying).length +
    [...metas.values()].filter((m) => m.qualifying).length;
  const bankedOrComing = roundTripped.size + qualifyingOpen;
  if (bankedOrComing < QUALIFY_TARGET && qualifyingOpen < 2 && openCount + orders.length < 4 && cashSol > 0.2) {
    const pool: Coin[] = [];
    for (const c of coins.values()) {
      if (held.has(c.mint) || pendingMints.has(c.mint) || c.complete) continue;
      if (roundTripped.has(c.mint) || (boughtLamports.get(c.mint) ?? 0) > 0) continue;
      if (c.realSol < 2.2 || c.trades < 4 || slot - c.lastSlot > 60) continue;
      pool.push(c);
    }
    pool.sort((a, b) => b.realSol - a.realSol || (a.mint < b.mint ? -1 : 1));
    if (pool.length > 0) {
      push(
        { side: "buy", mint: pool[0].mint, quote_lamports: String(QUALIFY_LAMPORTS), max_slippage_bps: 2500 },
        true,
      );
    }
  }

  // Occasional housekeeping so the coin map stays small on long windows.
  if (batchesSeen % 2000 === 0) {
    for (const [mint, c] of coins) {
      if (!held.has(mint) && !pendingMints.has(mint) && slot - c.lastSlot > 9000) coins.delete(mint);
    }
  }

  return orders.slice(0, 16);
}

async function main(): Promise<void> {
  const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
  for await (const line of rl) {
    const text = line.trim();
    if (!text) continue;
    let msg: any;
    try {
      msg = JSON.parse(text);
    } catch {
      continue;
    }
    if (msg.type === "batch") {
      let orders: any[] = [];
      try {
        orders = decide(msg);
      } catch {
        orders = [];
      }
      process.stdout.write(JSON.stringify({ type: "reply", seq: msg.seq, orders }) + "\n");
    } else if (msg.type === "done") {
      break;
    }
    // hello needs no reply; the first batch starts the conversation.
  }
}

main();
