// backtest_stoch_atr_ema.js
// Strategy: Stochastic (30m + 5m confirmation) + ATR SL/TP + EMA200 trend filter
// Pair: BTC/USDT
// Framework: Node.js + ccxt

import ccxt from "ccxt";

// ========== CONFIG ==========
const SYMBOL = ["MLNUSDT"];
const TF_TREND = "30m";
const TF_ENTRY = "5m";
const DAYS_HISTORY = 90;
const START_BALANCE = 100;
const RISK_PER_TRADE = 0.02;
const ATR_PERIOD = 14;
const ATR_SL_MULT = 1.5;
const ATR_TP_MULT = 2.5;
const STROCH_K = 14;
const STROCH_SMOOTH = 3;
const STROCH_D = 3;
const EMA_PERIOD = 200;
const MAX_CONFIRMATION_5M_BARS = 6;
const FETCH_LIMIT = 1000;
const REQUEST_DELAY_MS = 300;

const binance = new ccxt.binance({
  enableRateLimit: true,
  options: { defaultType: "future" },
});

// ========== HELPERS ==========
const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

async function fetchFullHistory(symbol, timeframe = "30m", days = 90) {
  const limit = FETCH_LIMIT;
  const since = Date.now() - days * 24 * 60 * 60 * 1000;
  let all = [];
  let sinceMs = since;

  while (true) {
    const candles = await binance.fetchOHLCV(symbol, timeframe, sinceMs, limit);
    if (!candles.length) break;
    all = all.concat(candles);
    // console.log(
    //   `Fetched ${candles.length} ${timeframe} candles, total: ${all.length}`
    // );
    if (candles.length < limit) break;
    sinceMs = candles[candles.length - 1][0] + 1;
    await sleep(REQUEST_DELAY_MS);
  }

  console.log(`✅ Done fetching ${timeframe} data (${all.length} candles)`);
  return all;
}

// Stochastic K/D
function computeRawK(highs, lows, closes, periodK) {
  const out = new Array(closes.length).fill(NaN);
  for (let i = 0; i < closes.length; i++) {
    if (i < periodK - 1) continue;
    let hh = Math.max(...highs.slice(i - periodK + 1, i + 1));
    let ll = Math.min(...lows.slice(i - periodK + 1, i + 1));
    const denom = hh - ll;
    out[i] = denom === 0 ? 0 : ((closes[i] - ll) / denom) * 100;
  }
  return out;
}

function smaArray(values, period) {
  const res = new Array(values.length).fill(NaN);
  for (let i = 0; i < values.length; i++) {
    if (i >= period - 1) {
      const slice = values.slice(i - period + 1, i + 1);
      const valid = slice.filter((v) => isFinite(v));
      if (valid.length)
        res[i] = valid.reduce((a, b) => a + b, 0) / valid.length;
    }
  }
  return res;
}

function emaArray(values, period) {
  const res = new Array(values.length).fill(NaN);
  const k = 2 / (period + 1);
  let prevEMA = values.find((v) => isFinite(v));
  for (let i = 0; i < values.length; i++) {
    if (!isFinite(values[i])) continue;
    if (!isFinite(prevEMA)) prevEMA = values[i];
    prevEMA = values[i] * k + prevEMA * (1 - k);
    res[i] = prevEMA;
  }
  return res;
}

function computeStoch(highs, lows, closes) {
  const rawK = computeRawK(highs, lows, closes, STROCH_K);
  const K = smaArray(rawK, STROCH_SMOOTH);
  const D = smaArray(K, STROCH_D);
  return { K, D };
}

function detectCrossover(K, D) {
  const n = K.length;
  if (n < 2) return null;
  const [kPrev, kNow] = [K[n - 2], K[n - 1]];
  const [dPrev, dNow] = [D[n - 2], D[n - 1]];
  if (
    !isFinite(kPrev) ||
    !isFinite(kNow) ||
    !isFinite(dPrev) ||
    !isFinite(dNow)
  )
    return null;
  if (kPrev <= dPrev && kNow > dNow) return "bull";
  if (kPrev >= dPrev && kNow < dNow) return "bear";
  return null;
}

function computeATR(highs, lows, closes, period = ATR_PERIOD) {
  const tr = [];
  for (let i = 0; i < closes.length; i++) {
    if (i === 0) {
      tr.push(highs[i] - lows[i]);
    } else {
      const prev = closes[i - 1];
      tr.push(
        Math.max(
          highs[i] - lows[i],
          Math.abs(highs[i] - prev),
          Math.abs(lows[i] - prev)
        )
      );
    }
  }
  return smaArray(tr, period);
}

function checkBarHit(entry, sl, tp, high, low, side) {
  if (side === "long") {
    const hitSL = low <= sl;
    const hitTP = high >= tp;
    if (hitSL && hitTP) return "SL";
    if (hitSL) return "SL";
    if (hitTP) return "TP";
    return null;
  } else {
    const hitSL = high >= sl;
    const hitTP = low <= tp;
    if (hitSL && hitTP) return "SL";
    if (hitSL) return "SL";
    if (hitTP) return "TP";
    return null;
  }
}

// ========== BACKTEST ==========
async function runBacktest(symbol) {
  console.log(`Loading data for ${symbol}...`);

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
  const atr30 = computeATR(t30_highs, t30_lows, t30_closes);
  const ema200 = emaArray(t30_closes, EMA_PERIOD);
  const stoch5 = computeStoch(t5_highs, t5_lows, t5_closes);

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

    const prev5 = t5_times[i - 1];
    const new30bar = prev5 < t30_times[j] && ts5 >= t30_times[j];
    if (!new30bar) continue;

    const K30 = stoch30.K.slice(0, j + 1);
    const D30 = stoch30.D.slice(0, j + 1);
    const cross30 = detectCrossover(K30, D30);
    if (!cross30) continue;

    // === EMA200 TREND FILTER ===
    const emaVal = ema200[j];
    const closeVal = t30_closes[j];
    if (!isFinite(emaVal)) continue;

    // only trade in direction of trend
    if (cross30 === "bull" && closeVal < emaVal) continue; // reject longs
    if (cross30 === "bear" && closeVal > emaVal) continue; // reject shorts

    let confirmed = false;
    let confirmIndex5 = -1;
    for (let k = 0; k < MAX_CONFIRMATION_5M_BARS; k++) {
      const idx5 = i + k;
      if (idx5 >= t5_closes.length) break;
      const K5 = stoch5.K.slice(0, idx5 + 1);
      const D5 = stoch5.D.slice(0, idx5 + 1);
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
    const stop =
      side === "long"
        ? entryPrice - ATR_SL_MULT * atrVal
        : entryPrice + ATR_SL_MULT * atrVal;
    const tp =
      side === "long"
        ? entryPrice + ATR_TP_MULT * atrVal
        : entryPrice - ATR_TP_MULT * atrVal;

    const perUnitRisk = Math.abs(entryPrice - stop);
    const usdRisk = balance * RISK_PER_TRADE;
    const qty = usdRisk / perUnitRisk;
    let exited = false;

    for (let m = entryIdx + 1; m < t5_closes.length; m++) {
      const hit = checkBarHit(
        entryPrice,
        stop,
        tp,
        t5_highs[m],
        t5_lows[m],
        side
      );
      if (hit) {
        const exitPrice = hit === "TP" ? tp : stop;
        const pnlUsd =
          side === "long"
            ? qty * (exitPrice - entryPrice)
            : qty * (entryPrice - exitPrice);
        balance += pnlUsd;
        trades.push({
          side,
          entryPrice,
          exitPrice,
          pnlUsd,
          reason: hit,
          date: new Date(t5_times[m]).toISOString(),
        });
        exited = true;
        break;
      }
    }

    if (!exited) {
      const last = t5_closes[t5_closes.length - 1];
      const pnlUsd =
        side === "long" ? qty * (last - entryPrice) : qty * (entryPrice - last);
      balance += pnlUsd;
      trades.push({
        side,
        entryPrice,
        exitPrice: last,
        pnlUsd,
        reason: "EOD",
        date: new Date(t5_times[t5_closes.length - 1]).toISOString(),
      });
    }

    i = Math.max(i, entryIdx);
  }

  const wins = trades.filter((t) => t.pnlUsd > 0).length;
  const losses = trades.filter((t) => t.pnlUsd <= 0).length;
  const winrate = trades.length ? ((wins / trades.length) * 100).toFixed(2) : 0;

  console.log("\n=== BACKTEST RESULTS (EMA200 filter) ===");
  console.log("Symbol:", symbol);
  console.log("Trades:", trades.length);
  console.log("Wins:", wins, "Losses:", losses, "Winrate:", winrate + "%");
  console.log("Balance:", START_BALANCE.toFixed(2), "→", balance.toFixed(2));
  console.log(trades.slice(-10));
}

for (const sym of SYMBOL) {
  await runBacktest(sym).catch(console.error);
}
