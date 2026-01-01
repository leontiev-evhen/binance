// backtest_v5_logic_V8_7.js
//
// ТЕСТ V8.7: (ОБ'ЄДНАННЯ V8.4 + V8.6)
// * 15m / 5m / EMA 200 / SMA-ATR
// * ❗️ ЗМІНА: Адаптивний SL (1.8 / 2.2)
// * ❗️ ЗМІНА: Адаптивний TP (2.5 / 3.0)

import ccxt from "ccxt";

// ========== CONFIG (V8.7) ==========
const TF_TREND = "15m";
const TF_ENTRY = "5m";
const DAYS_HISTORY = 90;

const RISK_PER_TRADE = 0.02;
const ATR_PERIOD = 14;
const EMA_PERIOD = 200;

// ❗️ V8.7: Адаптивний SL
const AVG_ATR_PERIOD = 50; // Період для "повільного" ATR
const ATR_SL_MULT_NORMAL = 1.8; // SL для низької волатильності
const ATR_SL_MULT_HIGH_VOL = 2.2; // SL для високої волатильності

// ❗️ V8.7: Адаптивний TP
const ATR_TP1_MULT_NORMAL = 2.5; // TP для низької волатильності
const ATR_TP1_MULT_HIGH_VOL = 3.0; // TP для високої волатильності

const PARTIAL_TP_PCT = 1.0;

const STROCH_K = 14;
const STROCH_SMOOTH = 3;
const STROCH_D = 3;
const STOCH_OVERBOUGHT = 80;
const STOCH_OVERSOLD = 20;

const MAX_CONFIRMATION_5M_BARS = 3;
const FETCH_LIMIT = 1000;
const REQUEST_DELAY_MS = 300;

const binance = new ccxt.binance({
  enableRateLimit: true,
  options: { defaultType: "future" },
});

// ========== HELPERS (Без змін) ==========
const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

async function fetchFullHistory(symbol, timeframe, days) {
  const limit = FETCH_LIMIT;
  const since = Date.now() - days * 24 * 60 * 60 * 1000;
  let allOHLCV = [];
  let fetchSince = since;

  while (true) {
    try {
      const ohlcv = await binance.fetchOHLCV(
        symbol,
        timeframe,
        fetchSince,
        limit
      );
      if (!ohlcv.length) break;
      allOHLCV = allOHLCV.concat(ohlcv);
      if (ohlcv.length < limit) break;
      fetchSince = ohlcv[ohlcv.length - 1][0] + 1;
      await sleep(REQUEST_DELAY_MS);
    } catch (e) {
      console.error(
        `Помилка завантаження ${symbol} ${timeframe}: ${e.message}`
      );
      return [];
    }
  }
  console.log(
    `   [${symbol}] Завантажено ${timeframe} даних (${allOHLCV.length} свічок)`
  );
  return allOHLCV;
}

function computeEMA(closes, period) {
  const emaArray = new Array(closes.length).fill(NaN);
  if (closes.length < period) return emaArray;
  const k = 2 / (period + 1);
  let sum = 0;
  for (let i = 0; i < period; i++) {
    sum += closes[i];
  }
  emaArray[period - 1] = sum / period;
  for (let i = period; i < closes.length; i++) {
    const lastEma = emaArray[i - 1];
    if (isFinite(lastEma)) {
      emaArray[i] = (closes[i] - lastEma) * k + lastEma;
    } else {
      let smaSum = 0;
      for (let j = i - period + 1; j <= i; j++) {
        smaSum += closes[j];
      }
      emaArray[i] = smaSum / period;
    }
  }
  return emaArray;
}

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
    raw[i] =
      denom === 0
        ? closes[i] === hh
          ? 100
          : 0
        : ((closes[i] - ll) / denom) * 100;
  }
  return raw;
}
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
function computeStoch(highs, lows, closes) {
  const rawK = computeRawK(highs, lows, closes, STROCH_K);
  const K = smaArray(rawK, STROCH_SMOOTH);
  const D = smaArray(K, STROCH_D);
  return { K, D };
}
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

// Ми все ще використовуємо SMA-ATR (як у V8)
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

/**
 * ❗️ ГОЛОВНА ЛОГІКА БЕКТЕСТУ V8.7 (Адаптивний SL + TP)
 */
export async function runSinglePairBacktest(symbol, startBalance) {
  const tf_trend_data = await fetchFullHistory(symbol, TF_TREND, DAYS_HISTORY);
  const tf_entry_data = await fetchFullHistory(symbol, TF_ENTRY, DAYS_HISTORY);

  if (!tf_trend_data.length || !tf_entry_data.length) {
    console.log(`   [${symbol}] ❌ Пропуск, недостатньо даних.`);
    return { trades: [], pnl: 0, winrate: 0, wins: 0, losses: 0 };
  }

  const t_trend_times = tf_trend_data.map((r) => r[0]);
  const t_trend_highs = tf_trend_data.map((r) => r[2]);
  const t_trend_lows = tf_trend_data.map((r) => r[3]);
  const t_trend_closes = tf_trend_data.map((r) => r[4]);

  const t5_times = tf_entry_data.map((r) => r[0]);
  const t5_opens = tf_entry_data.map((r) => r[1]);
  const t5_highs = tf_entry_data.map((r) => r[2]);
  const t5_lows = tf_entry_data.map((r) => r[3]);
  const t5_closes = tf_entry_data.map((r) => r[4]);

  const stoch_trend = computeStoch(t_trend_highs, t_trend_lows, t_trend_closes);
  const stoch5_full = computeStoch(t5_highs, t5_lows, t5_closes);
  const ema200_trend = computeEMA(t_trend_closes, EMA_PERIOD);

  // V8.7: Розраховуємо "швидкий" (14) та "повільний" (50) ATR
  const atr_trend_fast = computeATR(
    t_trend_highs,
    t_trend_lows,
    t_trend_closes,
    ATR_PERIOD
  );
  const atr_trend_slow = smaArray(atr_trend_fast, AVG_ATR_PERIOD);

  let balance = startBalance;
  const trades = [];
  let position = null;

  const startOffset = Math.max(EMA_PERIOD, ATR_PERIOD + AVG_ATR_PERIOD);
  for (let j = startOffset; j < t_trend_closes.length; j++) {
    if (position) continue;

    // --- Пошук сигналу V5 (Stochastic) ---
    const K_trend_slice = stoch_trend.K.slice(0, j + 1);
    const D_trend_slice = stoch_trend.D.slice(0, j + 1);
    const cross_trend = detectCrossover(K_trend_slice, D_trend_slice);
    if (!cross_trend) continue;

    const K_trend_last = stoch_trend.K[j];
    const D_trend_last = stoch_trend.D[j];

    let side = null;
    if (
      cross_trend === "bull" &&
      K_trend_last < STOCH_OVERSOLD &&
      D_trend_last < STOCH_OVERSOLD
    ) {
      side = "long";
    } else if (
      cross_trend === "bear" &&
      K_trend_last > STOCH_OVERBOUGHT &&
      D_trend_last > STOCH_OVERBOUGHT
    ) {
      side = "short";
    }
    if (!side) continue;

    // --- V6.1: ФІЛЬТР ТРЕНДУ (EMA 200) ---
    const currentPrice = t_trend_closes[j];
    const emaVal = ema200_trend[j];
    if (!isFinite(emaVal)) continue;

    if (side === "long" && currentPrice < emaVal) {
      continue;
    }
    if (side === "short" && currentPrice > emaVal) {
      continue;
    }

    // 2. Пошук 5m індексу
    const t_trend_close_time = t_trend_times[j];
    let startIdx5 = t5_times.findIndex((t) => t >= t_trend_close_time);
    if (startIdx5 === -1) continue;

    // 3. Пошук 5m підтвердження (3 свічки)
    let entryConfirmIdx5 = -1;
    for (let k = 0; k < MAX_CONFIRMATION_5M_BARS; k++) {
      const idx5 = startIdx5 + k;
      if (idx5 >= t5_closes.length - 1) break;

      const K5 = stoch5_full.K.slice(0, idx5 + 1);
      const D5 = stoch5_full.D.slice(0, idx5 + 1);
      const cross5 = detectCrossover(K5, D5);

      if (
        (side === "long" && cross5 === "bull") ||
        (side === "short" && cross5 === "bear")
      ) {
        entryConfirmIdx5 = idx5;
        break;
      }
    }
    if (entryConfirmIdx5 === -1) continue;

    // 4. Вхід
    const entryIdx = entryConfirmIdx5 + 1;
    if (entryIdx >= t5_closes.length) continue;

    const entryPrice = t5_opens[entryIdx];
    const atrVal = atr_trend_fast[j];

    if (!isFinite(atrVal) || atrVal <= Number.EPSILON) continue;

    // ❗️ V8.7: Адаптивний SL + TP
    const avgAtrVal = atr_trend_slow[j];
    if (!isFinite(avgAtrVal)) continue;

    const isHighVol = atrVal > avgAtrVal;

    // Визначаємо обидва множники
    const currentSlMult = isHighVol ? ATR_SL_MULT_HIGH_VOL : ATR_SL_MULT_NORMAL;
    const currentTpMult = isHighVol
      ? ATR_TP1_MULT_HIGH_VOL
      : ATR_TP1_MULT_NORMAL;

    const initialSL =
      side === "long"
        ? entryPrice - currentSlMult * atrVal // 1.8 або 2.2
        : entryPrice + currentSlMult * atrVal;

    const tp1 =
      side === "long"
        ? entryPrice + currentTpMult * atrVal // 2.5 або 3.0
        : entryPrice - currentTpMult * atrVal;

    // ❗️ V8.7: perUnitRisk тепер динамічний, що впливає на qty
    const perUnitRisk = Math.abs(entryPrice - initialSL);

    if (!isFinite(perUnitRisk) || perUnitRisk <= Number.EPSILON) continue;

    const usdRisk = balance * RISK_PER_TRADE;
    let qty_total = usdRisk / perUnitRisk;

    position = {
      side,
      entryPrice,
      initialSL,
      tp1,
      qty_total,
      qty_remaining: qty_total,
    };

    // 6. Моніторинг виходу
    for (let m = entryIdx + 1; m < t5_closes.length; m++) {
      const barHigh = t5_highs[m];
      const barLow = t5_lows[m];
      let exitPrice = 0;
      let reason = "";

      if (side === "long") {
        if (barLow <= position.initialSL) {
          exitPrice = position.initialSL;
          reason = "SL";
        } else if (barHigh >= position.tp1) {
          exitPrice = position.tp1;
          reason = "TP1";
        }
      } else {
        // short
        if (barHigh >= position.initialSL) {
          exitPrice = position.initialSL;
          reason = "SL";
        } else if (barLow <= position.tp1) {
          exitPrice = position.tp1;
          reason = "TP1";
        }
      }

      if (exitPrice > 0) {
        // V6.7: Округлення PnL
        const pnlUsd = parseFloat(
          (side === "long"
            ? position.qty_remaining * (exitPrice - entryPrice)
            : position.qty_remaining * (entryPrice - exitPrice)
          ).toFixed(8)
        );

        balance = parseFloat((balance + pnlUsd).toFixed(8));
        trades.push({ symbol, side, pnlUsd, reason });

        position = null;
        j = t_trend_times.findIndex((t) => t > t5_times[m]);
        if (j === -1) j = t_trend_closes.length;
        break;
      }
    }
  }

  const pnl = balance - startBalance;
  const wins = trades.filter((t) => t.pnlUsd > 0).length;
  const losses = trades.length - wins;
  const winrate = trades.length > 0 ? (wins / trades.length) * 100 : 0;

  return { trades, pnl, winrate, wins, losses };
}
