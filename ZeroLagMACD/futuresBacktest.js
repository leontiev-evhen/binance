// backtest_stoch_atr.js
// Backtest: Stochastic on 30m (signal) + 5m confirmation (entry) + ATR-based SL/TP
// Asset: BTC/USDT (futures USDT-M)
// No external TA libs used.

import ccxt from "ccxt";

// ========== CONFIG ==========
const SYMBOL = ["MLNUSDT"]; // trading pair
const TF_TREND = "30m"; // main TF
const TF_ENTRY = "5m"; // entry / optimal timing
const DAYS_HISTORY = 90; // fetch ~3 months
const START_BALANCE = 100; // USD
const RISK_PER_TRADE = 0.02; // 2% per trade
const ATR_PERIOD = 14;
const ATR_SL_MULT = 1.5;
const ATR_TP_MULT = 2.5;
const STROCH_K = 14;
const STROCH_SMOOTH = 3;
const STROCH_D = 3;
const MAX_CONFIRMATION_5M_BARS = 6; // up to 30m confirmation window
const FETCH_LIMIT = 1000;
const REQUEST_DELAY_MS = 300; // to avoid rate-limit

const binance = new ccxt.binance({
  enableRateLimit: true,
  options: { defaultType: "future" },
});

// ========== HELPERS ==========

// small delay helper
const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

// fetch full history (handles pagination)
async function fetchFullHistory(symbol, timeframe = "30m", days = 90) {
  const limit = FETCH_LIMIT;
  const since = Date.now() - days * 24 * 60 * 60 * 1000; // N days ago
  let allOHLCV = [];
  let fetchSince = since;

  while (true) {
    const ohlcv = await binance.fetchOHLCV(
      symbol,
      timeframe,
      fetchSince,
      limit
    );
    if (!ohlcv.length) break;

    allOHLCV = allOHLCV.concat(ohlcv);
    // console.log(
    //   `Fetched ${ohlcv.length} ${timeframe} candles, total: ${allOHLCV.length}`
    // );

    if (ohlcv.length < limit) break;

    fetchSince = ohlcv[ohlcv.length - 1][0] + 1;
    await sleep(REQUEST_DELAY_MS); // prevent rate-limit
  }

  console.log(
    `✅ Done fetching ${timeframe} data (${allOHLCV.length} candles)`
  );
  return allOHLCV;
}

// compute raw %K
function computeRawK(highs, lows, closes, periodK) {
  const raw = new Array(closes.length).fill(NaN);
  for (let i = 0; i < closes.length; i++) {
    if (i < periodK - 1) continue;
    let hh = -Infinity,
      ll = Infinity;
    for (let j = i - periodK + 1; j <= i; j++) {
      if (highs[j] > hh) hh = highs[j];
      if (lows[j] < ll) ll = lows[j];
    }
    const denom = hh - ll;
    raw[i] = denom === 0 ? 0 : ((closes[i] - ll) / denom) * 100;
  }
  return raw;
}

// simple SMA smoothing
function smaArray(values, period) {
  const res = new Array(values.length).fill(NaN);
  for (let i = 0; i < values.length; i++) {
    if (i >= period - 1) {
      let s = 0,
        c = 0;
      for (let j = i - period + 1; j <= i; j++) {
        if (isFinite(values[j])) {
          s += values[j];
          c++;
        }
      }
      res[i] = c === 0 ? NaN : s / c;
    }
  }
  return res;
}

// full Stochastic K/D arrays
function computeStoch(highs, lows, closes) {
  const rawK = computeRawK(highs, lows, closes, STROCH_K);
  const K = smaArray(rawK, STROCH_SMOOTH);
  const D = smaArray(K, STROCH_D);
  return { K, D };
}

// detect crossover
function detectCrossover(K, D) {
  const n = K.length;
  if (n < 2) return null;
  const [kPrev, kLast] = [K[n - 2], K[n - 1]];
  const [dPrev, dLast] = [D[n - 2], D[n - 1]];
  if (
    !isFinite(kPrev) ||
    !isFinite(kLast) ||
    !isFinite(dPrev) ||
    !isFinite(dLast)
  )
    return null;
  if (kPrev <= dPrev && kLast > dLast) return "bull";
  if (kPrev >= dPrev && kLast < dLast) return "bear";
  return null;
}

// ATR
function computeATR(highs, lows, closes, period = ATR_PERIOD) {
  const tr = [];
  for (let i = 0; i < closes.length; i++) {
    if (i === 0) {
      tr.push(highs[i] - lows[i]);
      continue;
    }
    const h = highs[i],
      l = lows[i],
      prevClose = closes[i - 1];
    tr.push(Math.max(h - l, Math.abs(h - prevClose), Math.abs(l - prevClose)));
  }
  return smaArray(tr, period);
}

// conservative hit detection
function checkBarHit(entryPrice, stopPrice, tpPrice, barHigh, barLow, side) {
  if (side === "long") {
    const hitSL = barLow <= stopPrice;
    const hitTP = barHigh >= tpPrice;
    if (hitSL && hitTP) return "SL";
    if (hitSL) return "SL";
    if (hitTP) return "TP";
    return null;
  } else {
    const hitSL = barHigh >= stopPrice;
    const hitTP = barLow <= tpPrice;
    if (hitSL && hitTP) return "SL";
    if (hitSL) return "SL";
    if (hitTP) return "TP";
    return null;
  }
}

// ========== BACKTEST ==========
async function runBacktest(symbol) {
  console.log(`Loading ~${DAYS_HISTORY} days of data for ${symbol}...`);

  const tf30 = await fetchFullHistory(symbol, TF_TREND, DAYS_HISTORY);
  const tf5 = await fetchFullHistory(symbol, TF_ENTRY, DAYS_HISTORY);

  const t30_times = tf30.map((r) => r[0]);
  const t30_highs = tf30.map((r) => r[2]);
  const t30_lows = tf30.map((r) => r[3]);
  const t30_closes = tf30.map((r) => r[4]);

  const t5_times = tf5.map((r) => r[0]);
  const t5_highs = tf5.map((r) => r[2]);
  const t5_lows = tf5.map((r) => r[3]);
  const t5_closes = tf5.map((r) => r[4]);

  const stoch30 = computeStoch(t30_highs, t30_lows, t30_closes);
  const atr30 = computeATR(t30_highs, t30_lows, t30_closes, ATR_PERIOD);
  const stoch5_full = computeStoch(t5_highs, t5_lows, t5_closes);

  let balance = START_BALANCE;
  const trades = [];

  for (let i = 1; i < t5_closes.length; i++) {
    const ts5 = t5_times[i];
    let j = -1;
    for (let k = 0; k < t30_times.length; k++) {
      if (t30_times[k] <= ts5) j = k;
      else break;
    }
    if (j < 0) continue;

    const prev5ts = t5_times[i - 1];
    const isFirst5After30Close = prev5ts < t30_times[j] && ts5 >= t30_times[j];
    if (!isFirst5After30Close) continue;

    const K30_slice = stoch30.K.slice(0, j + 1);
    const D30_slice = stoch30.D.slice(0, j + 1);
    const cross30 = detectCrossover(K30_slice, D30_slice);
    if (!cross30) continue;

    let confirmed = false;
    let confirmIndex5 = -1;
    for (let k = 0; k < MAX_CONFIRMATION_5M_BARS; k++) {
      const idx5 = i + k;
      if (idx5 >= t5_closes.length) break;
      const K5 = stoch5_full.K.slice(0, idx5 + 1);
      const D5 = stoch5_full.D.slice(0, idx5 + 1);
      const cross5 = detectCrossover(K5, D5);
      if (
        (cross30 === "bull" && cross5 === "bull") ||
        (cross30 === "bear" && cross5 === "bear")
      ) {
        confirmed = true;
        confirmIndex5 = idx5;
        break;
      }
    }

    if (!confirmed) continue;

    const entryIdx = confirmIndex5;
    const entryPrice = t5_closes[entryIdx];
    const atrVal = atr30[j];
    if (!isFinite(atrVal) || atrVal <= 0) continue;

    const side = cross30 === "bull" ? "long" : "short";
    const stopPrice =
      side === "long"
        ? entryPrice - ATR_SL_MULT * atrVal
        : entryPrice + ATR_SL_MULT * atrVal;
    const tpPrice =
      side === "long"
        ? entryPrice + ATR_TP_MULT * atrVal
        : entryPrice - ATR_TP_MULT * atrVal;

    const perUnitRisk = Math.abs(entryPrice - stopPrice);
    const usdRisk = balance * RISK_PER_TRADE;
    const qty = usdRisk / perUnitRisk;
    let exited = false;

    for (let m = entryIdx + 1; m < t5_closes.length; m++) {
      const hit = checkBarHit(
        entryPrice,
        stopPrice,
        tpPrice,
        t5_highs[m],
        t5_lows[m],
        side
      );
      if (hit) {
        const exitPrice = hit === "TP" ? tpPrice : stopPrice;
        const pnlUsd =
          side === "long"
            ? qty * (exitPrice - entryPrice)
            : qty * (entryPrice - exitPrice);
        balance += pnlUsd;
        trades.push({
          side,
          entryTime: new Date(t5_times[entryIdx]).toISOString(),
          entryPrice,
          exitTime: new Date(t5_times[m]).toISOString(),
          exitPrice,
          pnlUsd,
          reason: hit,
        });
        exited = true;
        break;
      }
    }

    if (!exited) {
      const lastP = t5_closes[t5_closes.length - 1];
      const pnlUsd =
        side === "long"
          ? qty * (lastP - entryPrice)
          : qty * (entryPrice - lastP);
      balance += pnlUsd;
      trades.push({
        side,
        entryTime: new Date(t5_times[entryIdx]).toISOString(),
        entryPrice,
        exitTime: new Date(t5_times[t5_closes.length - 1]).toISOString(),
        exitPrice: lastP,
        pnlUsd,
        reason: "EOD",
      });
    }

    i = Math.max(i, entryIdx);
  }

  const wins = trades.filter((t) => t.pnlUsd > 0).length;
  const losses = trades.filter((t) => t.pnlUsd <= 0).length;
  const winrate = trades.length ? ((wins / trades.length) * 100).toFixed(2) : 0;

  console.log("\n=== BACKTEST RESULTS ===");
  console.log("Symbol:", symbol);
  console.log("Trades:", trades.length);
  console.log("Wins:", wins, "Losses:", losses, "Winrate:", winrate + "%");
  console.log(
    "Start:",
    START_BALANCE.toFixed(2),
    "→ Final:",
    balance.toFixed(2)
  );
  console.log(trades.slice(-10));
}

for (const sym of SYMBOL) {
  await runBacktest(sym).catch(console.error);
}
