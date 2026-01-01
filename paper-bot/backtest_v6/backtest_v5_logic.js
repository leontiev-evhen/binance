// backtest_v5_logic.js
//
// V5.1 (з Фільтром Тренду)
// 1. Додано 200 EMA на 30m графік.
// 2. LONG-сигнали (Stoch < 20) беруться ТІЛЬКИ, якщо ціна > EMA 200.
// 3. SHORT-сигнали (Stoch > 80) беруться ТІЛЬКИ, якщо ціна < EMA 200.

import ccxt from "ccxt";

// ========== CONFIG (З вашого бектесту +76.15%) ==========
const TF_TREND = "15m";
const TF_ENTRY = "5m";
const DAYS_HISTORY = 90;

const RISK_PER_TRADE = 0.02;
const ATR_PERIOD = 14;

// ❗️ V5.1: Налаштування фільтру EMA
const EMA_PERIOD = 200;

const ATR_SL_MULT = 2.0;
const ATR_TP1_MULT = 2.5;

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

// ========== HELPERS (Додано computeEMA) ==========
const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

async function fetchFullHistory(symbol, timeframe, days) {
  /* ... (код без змін) ... */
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
      return []; // Повертаємо порожній масив у разі помилки
    }
  }
  console.log(
    `   [${symbol}] Завантажено ${timeframe} даних (${allOHLCV.length} свічок)`
  );
  return allOHLCV;
}

/**
 * ❗️ НОВА ФУНКЦІЯ: Розраховує EMA
 */
function computeEMA(closes, period) {
  const emaArray = new Array(closes.length).fill(NaN);
  if (closes.length < period) return emaArray;

  const k = 2 / (period + 1); // Коефіцієнт згладжування

  // Ініціалізація: перша EMA = SMA
  let sum = 0;
  for (let i = 0; i < period; i++) {
    sum += closes[i];
  }
  emaArray[period - 1] = sum / period;

  // Розрахунок решти EMA
  for (let i = period; i < closes.length; i++) {
    emaArray[i] = (closes[i] - emaArray[i - 1]) * k + emaArray[i - 1];
  }
  return emaArray;
}

/**
 * ❗️ ГОЛОВНА ЛОГІКА БЕКТЕСТУ V5.1 (для 1 пари)
 * @param {string} symbol - Назва пари (напр. "BTC/USDT")
 * @param {number} startBalance - Початковий баланс для *цієї* пари
 * @returns {Promise<{trades: Array, pnl: number, winrate: number}>}
 */
export async function runSinglePairBacktest(symbol, startBalance) {
  const tf30 = await fetchFullHistory(symbol, TF_TREND, DAYS_HISTORY);
  const tf5 = await fetchFullHistory(symbol, TF_ENTRY, DAYS_HISTORY);

  if (!tf30.length || !tf5.length) {
    console.log(`   [${symbol}] ❌ Пропуск, недостатньо даних.`);
    return { trades: [], pnl: 0, winrate: 0, wins: 0, losses: 0 };
  }

  const t30_times = tf30.map((r) => r[0]);
  const t30_highs = tf30.map((r) => r[2]);
  const t30_lows = tf30.map((r) => r[3]);
  const t30_closes = tf30.map((r) => r[4]);

  const t5_times = tf5.map((r) => r[0]);
  const t5_opens = tf5.map((r) => r[1]);
  const t5_highs = tf5.map((r) => r[2]);
  const t5_lows = tf5.map((r) => r[3]);
  const t5_closes = tf5.map((r) => r[4]);

  // Розрахунок індикаторів
  const stoch30 = computeStoch(t30_highs, t30_lows, t30_closes);
  const atr30 = computeATR(t30_highs, t30_lows, t30_closes, ATR_PERIOD);
  const stoch5_full = computeStoch(t5_highs, t5_lows, t5_closes);

  // ❗️ V5.1: Розраховуємо EMA 200 на 30m
  const ema200_30 = computeEMA(t30_closes, EMA_PERIOD);

  let balance = startBalance;
  const trades = [];
  let position = null; // { side, entryPrice, qty, ... }

  // 1. Цикл по 30m свічках (пошук сигналу)
  // Починаємо пізніше, щоб EMA встигла "прогрітися"
  for (let j = EMA_PERIOD; j < t30_closes.length; j++) {
    if (position) continue;

    // --- Пошук сигналу V5 (Stochastic) ---
    const K30_slice = stoch30.K.slice(0, j + 1);
    const D30_slice = stoch30.D.slice(0, j + 1);
    const cross30 = detectCrossover(K30_slice, D30_slice);
    if (!cross30) continue;

    const K30_last = stoch30.K[j];
    const D30_last = stoch30.D[j];
    let side = null;

    if (
      cross30 === "bull" &&
      K30_last < STOCH_OVERSOLD &&
      D30_last < STOCH_OVERSOLD
    ) {
      side = "long";
    } else if (
      cross30 === "bear" &&
      K30_last > STOCH_OVERBOUGHT &&
      D30_last > STOCH_OVERBOUGHT
    ) {
      side = "short";
    }
    if (!side) continue;

    // --- ❗️ V5.1: НОВИЙ ФІЛЬТР ТРЕНДУ (EMA 200) ---
    const currentPrice = t30_closes[j];
    const emaVal = ema200_30[j];
    if (!isFinite(emaVal)) continue; // EMA ще не розрахувалася

    if (side === "long" && currentPrice < emaVal) {
      // console.log(`[${symbol}] ⚪️ LONG-сигнал пропущено (Ціна < EMA 200)`);
      continue; // Ігноруємо LONG, бо ми у низхідному тренді
    }
    if (side === "short" && currentPrice > emaVal) {
      // console.log(`[${symbol}] ⚪️ SHORT-сигнал пропущено (Ціна > EMA 200)`);
      continue; // Ігноруємо SHORT, бо ми у висхідному тренді
    }
    // --- Кінець Фільтру Тренду ---

    // 2. Пошук 5m індексу
    /* ... (код без змін) ... */
    const t30_close_time = t30_times[j];
    let startIdx5 = t5_times.findIndex((t) => t >= t30_close_time);
    if (startIdx5 === -1) continue;

    // 3. Пошук 5m підтвердження
    /* ... (код без змін) ... */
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

    // 4. Вхід (як у вашому бектесті)
    /* ... (код без змін) ... */
    const entryIdx = entryConfirmIdx5 + 1;
    if (entryIdx >= t5_closes.length) continue;

    const entryPrice = t5_opens[entryIdx];
    const atrVal = atr30[j];
    if (!isFinite(atrVal) || atrVal <= 0) continue;

    const initialSL =
      side === "long"
        ? entryPrice - ATR_SL_MULT * atrVal
        : entryPrice + ATR_SL_MULT * atrVal;
    const tp1 =
      side === "long"
        ? entryPrice + ATR_TP1_MULT * atrVal
        : entryPrice - ATR_TP1_MULT * atrVal;

    const perUnitRisk = Math.abs(entryPrice - initialSL);
    if (perUnitRisk <= 0) continue;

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
    /* ... (код без змін) ... */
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
        const pnlUsd =
          side === "long"
            ? position.qty_remaining * (exitPrice - entryPrice)
            : position.qty_remaining * (entryPrice - exitPrice);

        balance += pnlUsd;
        trades.push({ symbol, side, pnlUsd, reason });

        position = null; // Вийшли з угоди
        j = t30_times.findIndex((t) => t > t5_times[m]); // Синхронізація
        break; // Виходимо з циклу моніторингу
      }
    } // кінець циклу моніторингу
  } // кінець циклу 30m

  const pnl = balance - startBalance;
  const wins = trades.filter((t) => t.pnlUsd > 0).length;
  const losses = trades.length - wins;
  const winrate = trades.length > 0 ? (wins / trades.length) * 100 : 0;

  return { trades, pnl, winrate, wins, losses };
}

// (Копіпаст 5-ти функцій індикаторів)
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
    if (denom === 0) {
      raw[i] = closes[i] === hh ? 100 : 0;
    } else {
      raw[i] = ((closes[i] - ll) / denom) * 100;
    }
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
