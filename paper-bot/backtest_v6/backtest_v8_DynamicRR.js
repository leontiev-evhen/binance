// backtest_v8_DynamicRR.js
//
// ❗️ ВЕРСІЯ V8 (V5 Engine + V7 Risk)
// Логіка входу: V5 (StochRSI NoEMA) - 1796 угод.
// Логіка Ризику: V7 (Динамічний SL/TP на основі ADX).
// МЕТА: Зберегти високу частоту угод V5, але покращити PnL за рахунок V7 R:R.

import ccxt from "ccxt";

// ========== CONFIG ==========
const TF_TREND = "30m";
const TF_ENTRY = "5m";
const DAYS_HISTORY = 90;

const RISK_PER_TRADE = 0.02;
const ATR_PERIOD = 14;

// ❗️ V8: Налаштування ADX (лише для розрахунку ризику)
const ADX_PERIOD = 14;

// ❗️ V8: WARMUP_PERIOD з V5 (базовий)
const WARMUP_PERIOD = 30;

// ❗️ V8: Мультиплікатори SL/TP тепер динамічні, ці константи не використовуються
// const ATR_SL_MULT = 2.0;
// const ATR_TP1_MULT = 2.5;

const STROCH_K = 14;
const STROCH_SMOOTH = 3;
const STROCH_D = 3;
const STOCH_OVERBOUGHT = 80;
const STOCH_OVERSOLD = 20;

const MAX_CONFIRMATION_5M_BARS = 5;
const FETCH_LIMIT = 1000;
const REQUEST_DELAY_MS = 300;

const binance = new ccxt.binance({
  enableRateLimit: true,
  options: { defaultType: "future" },
});

// ========== HELPERS ==========
const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

async function fetchFullHistory(symbol, timeframe, days) {
  /* ... (код fetchFullHistory без змін) ... */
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

/**
 * ❗️ ГОЛОВНА ЛОГІКА БЕКТЕСТУ V8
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

  // Розрахунок індикаторів V5
  const stoch30 = computeStoch(t30_highs, t30_lows, t30_closes);
  const atr30 = computeATR(t30_highs, t30_lows, t30_closes, ATR_PERIOD);
  const stoch5_full = computeStoch(t5_highs, t5_lows, t5_closes);

  // --- ❗️ V8: Додаємо ADX (лише для розрахунку ризику) ---
  const { adx } = computeADX(t30_highs, t30_lows, t30_closes, ADX_PERIOD);

  let balance = startBalance;
  const trades = [];
  let position = null;

  // 1. Цикл по 30m свічках
  for (let j = WARMUP_PERIOD; j < t30_closes.length; j++) {
    if (position) continue;

    // --- Пошук сигналу V5 (Stochastic) ---
    // (Логіка V5 залишається БЕЗ ЗМІН, без фільтрів)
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

    // --- ❗️ ФІЛЬТРИ V6/V7 ВИДАЛЕНІ ---
    // (Ми не фільтруємо за SMA або ADX)

    // 2. Пошук 5m індексу
    const t30_close_time = t30_times[j];
    let startIdx5 = t5_times.findIndex((t) => t >= t30_close_time);
    if (startIdx5 === -1) continue;

    // 3. Пошук 5m підтвердження (Логіка V5)
    let entryConfirmIdx5 = -1;
    for (let k = 0; k < MAX_CONFIRMATION_5M_BARS; k++) {
      /* ... (логіка 5m підтвердження StochRSI без змін) ... */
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
    const atrVal = atr30[j];
    const adxVal = adx[j]; // ❗️ V8: Отримуємо ADX

    // Перевірка, чи готові ATR та ADX
    if (!isFinite(atrVal) || atrVal <= 0 || !isFinite(adxVal)) {
      continue;
    }

    // --- ❗️ V8: Динамічні SL та TP на основі ADX (з V7) ---
    // V8 (Пункт 4): Динамічний SL
    let slMult = 2.0; // Стандарт
    if (adxVal > 35) slMult = 1.5; // Сильний тренд = вузький SL
    else if (adxVal < 20) slMult = 2.5; // Флет = широкий SL

    // V8 (Пункт 2): Динамічний R:R (для TP)
    let rrMultiplier = 1.5; // Стандарт (флет / слабкий тренд)
    if (adxVal > 35) rrMultiplier = 3.0; // Сильний тренд = великий TP
    else if (adxVal > 25) rrMultiplier = 2.0; // Помірний тренд

    const slDistance = slMult * atrVal;
    const tpDistance = slDistance * rrMultiplier; // TP = (Дистанція SL) * (R:R мультиплікатор)

    const initialSL =
      side === "long" ? entryPrice - slDistance : entryPrice + slDistance;
    const tp1 =
      side === "long" ? entryPrice + tpDistance : entryPrice - tpDistance;
    // --- Кінець Динамічного Ризику V8 ---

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
    for (let m = entryIdx + 1; m < t5_closes.length; m++) {
      /* ... (логіка моніторингу виходу без змін) ... */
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

        position = null;
        j = t30_times.findIndex((t) => t > t5_times[m]);
        break;
      }
    } // кінець циклу моніторингу
  } // кінець циклу 30m

  const pnl = balance - startBalance;
  const wins = trades.filter((t) => t.pnlUsd > 0).length;
  const losses = trades.length - wins;
  const winrate = trades.length > 0 ? (wins / trades.length) * 100 : 0;

  return { trades, pnl, winrate, wins, losses };
}

// ===============================================
// ❗️❗️❗️ ФУНКЦІЇ V8 (ADX/SMMA + V5) ❗️❗️❗️
// ===============================================

/**
 * V8: Розраховує згладжену ковзну середню (SMMA / Wilder's MA).
 * (Використовується ТІЛЬКИ для ADX).
 */
function smmaArray(values, period) {
  const res = new Array(values.length).fill(NaN);
  let currentSum = 0;

  for (let i = 0; i < values.length; i++) {
    if (!isFinite(values[i])) {
      res[i] = NaN;
      continue;
    }

    if (i < period - 1) {
      currentSum += values[i];
    } else if (i === period - 1) {
      currentSum += values[i];
      res[i] = currentSum / period;
    } else {
      const prevSMMA = res[i - 1];
      if (isFinite(prevSMMA)) {
        res[i] = (prevSMMA * (period - 1) + values[i]) / period;
      } else {
        // Якщо SMMA збилася, починаємо розрахунок заново
        currentSum = 0;
        for (let j = i - period + 1; j <= i; j++) {
          if (isFinite(values[j])) currentSum += values[j];
        }
        res[i] = currentSum / period;
      }
    }
  }
  return res;
}

/**
 * V8: Розраховує повний Average Directional Index (ADX).
 */
function computeADX(highs, lows, closes, period = 14) {
  const tr = new Array(highs.length).fill(NaN);
  const pdm = new Array(highs.length).fill(NaN); // Plus Directional Movement
  const mdm = new Array(highs.length).fill(NaN); // Minus Directional Movement

  // Крок 1: Розрахунок TR, +DM, -DM
  for (let i = 1; i < highs.length; i++) {
    const prevClose = closes[i - 1];
    const h = highs[i],
      l = lows[i];
    const prevH = highs[i - 1],
      prevL = lows[i - 1];

    // TR (True Range)
    tr[i] = Math.max(h - l, Math.abs(h - prevClose), Math.abs(l - prevClose));

    // Directional Movement
    const upMove = h - prevH;
    const downMove = prevL - l;

    pdm[i] = upMove > downMove && upMove > 0 ? upMove : 0;
    mdm[i] = downMove > upMove && downMove > 0 ? downMove : 0;
  }

  // Крок 2: Згладжування (використовуємо smmaArray)
  const smoothTR = smmaArray(tr, period);
  const smoothPDM = smmaArray(pdm, period);
  const smoothMDM = smmaArray(mdm, period);

  const pdi = new Array(highs.length).fill(NaN); // Plus Directional Indicator (+DI)
  const mdi = new Array(highs.length).fill(NaN); // Minus Directional Indicator (-DI)
  const dx = new Array(highs.length).fill(NaN); // Directional Movement Index

  // Крок 3: Розрахунок +DI, -DI, DX
  for (let i = period; i < highs.length; i++) {
    const sTR = smoothTR[i];

    if (sTR === 0 || !isFinite(sTR)) {
      pdi[i] = pdi[i - 1] || 0;
      mdi[i] = mdi[i - 1] || 0;
    } else {
      pdi[i] = (smoothPDM[i] / sTR) * 100;
      mdi[i] = (smoothMDM[i] / sTR) * 100;
    }

    const diSum = pdi[i] + mdi[i];

    if (diSum === 0) {
      dx[i] = 0;
    } else {
      dx[i] = (Math.abs(pdi[i] - mdi[i]) / diSum) * 100;
    }
  }

  // Крок 4: Розрахунок ADX (згладжений DX)
  const adx = smmaArray(dx, period);

  return { adx, pdi, mdi };
}

// ===============================================
// ❗️❗️❗️ ОРИГІНАЛЬНІ ФУНКЦІЇ V5 (Без змін) ❗️❗️❗️
// ===============================================

/**
 * Розраховує %K Стохастика
 */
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

/**
 * Оригінальна smaArray (використовується для Stoch та ATR)
 */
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

/**
 * Розраховує Стохастик
 */
function computeStoch(highs, lows, closes) {
  const rawK = computeRawK(highs, lows, closes, STROCH_K);
  const K = smaArray(rawK, STROCH_SMOOTH);
  const D = smaArray(K, STROCH_D);
  return { K, D };
}

/**
 * Виявляє перетин Стохастика
 */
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

/**
 * Розраховує ATR (з використанням smaArray)
 */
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
  // Ваша версія ATR використовує SMA(TR)
  return smaArray(tr, period);
}
