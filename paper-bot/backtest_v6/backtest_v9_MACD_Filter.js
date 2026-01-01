// backtest_v10_ZLMACD.js
//
// ❗️ ВЕРСІЯ V10 (Zero Lag MACD Strategy)
// 1. Повністю видалено Stochastic.
// 2. Повністю видалено ADX.
// 3. Додано computeZLEMA та computeZLMACD (на базі вашого коду).
// 4. Логіка входу:
//    - LONG: ZLMACD Line > 0 ТА ZLMACD Hist перетинає 0 знизу вгору.
//    - SHORT: ZLMACD Line < 0 ТА ZLMACD Hist перетинає 0 зверху вниз.
// 5. Повернено фіксований ризик (SL/TP на базі ATR).

import ccxt from "ccxt";

// ========== ❗️ ГОЛОВНІ НАЛАШТУВАННЯ ТЕСТУ ❗️ ==========
const START_BALANCE = 1000;
const SYMBOLS_TO_TEST = [
  "BTC/USDT",
  //   "ETH/USDT",
  //   "BNB/USDT",
  //   "XRP/USDT",
  //   "LTC/USDT",
  //   "SOL/USDT",
  //   "AVAX/USDT",
  //   "ADA/USDT",
  //   "SUI/USDT",
  //   "APT/USDT",
  //   "OP/USDT",
  //   "ARB/USDT",
  //   "DOGE/USDT",
  //   "LINK/USDT",
  //   "UNI/USDT",
  //   "AAVE/USDT",
  //   "FIL/USDT",
  //   "ATOM/USDT",
];
// ======================================================

// ========== CONFIG V10 ==========
const TF_TREND = "30m";
const TF_ENTRY = "5m";
const DAYS_HISTORY = 90;

const RISK_PER_TRADE = 0.02;

// ❗️ V10: Налаштування ZLMACD
const FAST_LENGTH = 12;
const SLOW_LENGTH = 26;
const SIGNAL_LENGTH = 9;

// ❗️ V10: Повертаємо фіксований ризик, оскільки ADX видалено
const ATR_PERIOD = 14;
const ATR_SL_MULT = 2.0;
const ATR_TP1_MULT = 2.5;

const WARMUP_PERIOD = 30; // Залишаємо для прогріву ATR та ZLMACD
const MAX_CONFIRMATION_5M_BARS = 5; // V5 логіка підтвердження ЗАЛИШАЄТЬСЯ
const FETCH_LIMIT = 1000;
const REQUEST_DELAY_MS = 300;

const binance = new ccxt.binance({
  enableRateLimit: true,
  options: { defaultType: "future" },
});

// ========== HELPERS ==========
const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

async function fetchFullHistory(symbol, timeframe, days) {
  /* ... (код fetchFullHistory з V8 - без змін) ... */
  const limit = FETCH_LIMIT;
  const since = Date.now() - days * 24 * 60 * 60 * 1000;
  let allOHLCV = [];
  let fetchSince = since;

  console.log(`[${symbol}] Завантаження ${timeframe} даних за ${days} днів...`);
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
 * ❗️ ГОЛОВНА ЛОГІКА БЕКТЕСТУ V10
 */
export async function runSinglePairBacktest(symbol, startBalance) {
  const tf30 = await fetchFullHistory(symbol, TF_TREND, DAYS_HISTORY);
  const tf5 = await fetchFullHistory(symbol, TF_ENTRY, DAYS_HISTORY);

  if (!tf30.length || !tf5.length) {
    console.log(`   [${symbol}] ❌ Пропуск, недостатньо даних.`);
    return { trades: [], pnl: 0, winrate: 0, wins: 0, losses: 0, symbol };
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

  // --- ❗️ V10: Розрахунок Індикаторів ---
  // Stoch та ADX видалено
  const atr30 = computeATR(t30_highs, t30_lows, t30_closes, ATR_PERIOD);

  // ❗️ V10: Розраховуємо ZLMACD
  const zlmacd30 = computeZLMACD(
    t30_closes,
    FAST_LENGTH,
    SLOW_LENGTH,
    SIGNAL_LENGTH
  );

  // ❗️ V10: Розраховуємо 5хв ZLMACD для підтвердження
  // (Ми використовуємо ту саму логіку "перетину" для 5хв)
  const zlmacd5_full = computeZLMACD(
    t5_closes,
    FAST_LENGTH,
    SLOW_LENGTH,
    SIGNAL_LENGTH
  );
  // --- Кінець V10 Індикаторів ---

  let balance = startBalance;
  const trades = [];
  let position = null;

  // 1. Цикл по 30m свічках
  for (let j = WARMUP_PERIOD; j < t30_closes.length; j++) {
    if (position) continue;

    // --- ❗️ V10: Пошук сигналу ZLMACD ---
    const macdLine = zlmacd30.macdLine[j];
    const hist_prev = zlmacd30.histogram[j - 1];
    const hist_last = zlmacd30.histogram[j];

    if (!isFinite(macdLine) || !isFinite(hist_prev) || !isFinite(hist_last)) {
      continue; // Прогрів
    }

    let side = null;

    if (
      macdLine > 0 && // 1. Тренд ВГОРУ
      hist_prev <= 0 && // 2. Гістограма була на відкаті
      hist_last > 0 // 3. Гістограма ПЕРЕТНУЛА нуль (кінець відкату)
    ) {
      side = "long";
    } else if (
      macdLine < 0 && // 1. Тренд ВНИЗ
      hist_prev >= 0 && // 2. Гістограма була на відскоку
      hist_last < 0 // 3. Гістограма ПЕРЕТНУЛА нуль (кінець відскоку)
    ) {
      side = "short";
    }
    // --- Кінець V10 Сигналу ---

    if (!side) continue;

    // 2. Пошук 5m індексу (без змін)
    const t30_close_time = t30_times[j];
    let startIdx5 = t5_times.findIndex((t) => t >= t30_close_time);
    if (startIdx5 === -1) continue;

    // 3. ❗️ V10: Пошук 5m підтвердження (на ZLMACD)
    let entryConfirmIdx5 = -1;
    for (let k = 0; k < MAX_CONFIRMATION_5M_BARS; k++) {
      const idx5 = startIdx5 + k;
      if (idx5 >= t5_closes.length - 1) break;

      // Перевіряємо 5-хвилинний перетин гістограми
      const hist5_prev = zlmacd5_full.histogram[idx5 - 1];
      const hist5_last = zlmacd5_full.histogram[idx5];

      if (!isFinite(hist5_prev) || !isFinite(hist5_last)) continue;

      const cross5_bull = hist5_prev <= 0 && hist5_last > 0;
      const cross5_bear = hist5_prev >= 0 && hist5_last < 0;

      if (
        (side === "long" && cross5_bull) ||
        (side === "short" && cross5_bear)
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

    if (!isFinite(atrVal) || atrVal <= 0) {
      continue;
    }

    // --- ❗️ V10: Фіксований Ризик (без ADX) ---
    const slDistance = ATR_SL_MULT * atrVal;
    const tpDistance = ATR_TP1_MULT * atrVal;

    const initialSL =
      side === "long" ? entryPrice - slDistance : entryPrice + slDistance;
    const tp1 =
      side === "long" ? entryPrice + tpDistance : entryPrice - tpDistance;
    // --- Кінець V10 Ризику ---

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

    // 6. Моніторинг виходу (Логіка V8 - без змін)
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

  return { symbol, trades, pnl, winrate, wins, losses };
}

// ===============================================
// ❗️❗️❗️ НОВІ ФУНКЦІЇ V10 (ZLMACD) ❗️❗️❗️
// ===============================================

/**
 * Розраховує EMA (з V9, на базі V8)
 */
function computeEMA(closes, period) {
  const k = 2 / (period + 1);
  const emas = new Array(closes.length).fill(NaN);
  let ema = NaN;
  for (let i = 0; i < closes.length; i++) {
    if (!isFinite(closes[i])) {
      emas[i] = NaN;
      continue;
    }
    if (isNaN(ema)) {
      let sum = 0,
        count = 0;
      for (let j = 0; j <= i; j++) {
        if (isFinite(closes[j])) {
          sum += closes[j];
          count++;
        }
      }
      if (count > 0) ema = sum / count;
    } else {
      ema = (closes[i] - ema) * k + ema;
    }
    if (!isNaN(ema) && i >= period - 1) {
      emas[i] = ema;
    }
  }
  return emas;
}

/**
 * ❗️ V10: Розраховує Zero Lag EMA (DEMA)
 * (ma1 * 2) - ma2
 */
function computeZLEMA(closes, period) {
  const ma1 = computeEMA(closes, period);
  const ma2 = computeEMA(ma1, period); // EMA від EMA

  const zlemas = new Array(closes.length).fill(NaN);
  for (let i = 0; i < closes.length; i++) {
    if (isFinite(ma1[i]) && isFinite(ma2[i])) {
      zlemas[i] = 2 * ma1[i] - ma2[i];
    }
  }
  return zlemas;
}

/**
 * ❗️ V10: Розраховує Zero Lag MACD
 * (На базі коду Pine Script, але з DEMA замість SMA/EMA)
 */
function computeZLMACD(closes, fastPeriod, slowPeriod, signalPeriod) {
  // 1. Розрахунок ліній ZLEMA
  const zerolagEMA = computeZLEMA(closes, fastPeriod);
  const zerolagslowMA = computeZLEMA(closes, slowPeriod);

  const macdLine = new Array(closes.length).fill(NaN);
  const signalLine = new Array(closes.length).fill(NaN);
  const histogram = new Array(closes.length).fill(NaN);

  // 2. Розрахунок лінії MACD (ZLEMA Fast - ZLEMA Slow)
  for (let i = 0; i < closes.length; i++) {
    if (isFinite(zerolagEMA[i]) && isFinite(zerolagslowMA[i])) {
      macdLine[i] = zerolagEMA[i] - zerolagslowMA[i];
    }
  }

  // 3. Розрахунок Signal Line (ZLEMA від лінії MACD)
  // (useOldAlgo = false, (2 * emasig1) - emasig2)
  const signalZLEMA = computeZLEMA(macdLine, signalPeriod);

  // 4. Розрахунок Гістограми
  for (let i = 0; i < closes.length; i++) {
    if (isFinite(signalZLEMA[i]) && isFinite(macdLine[i])) {
      signalLine[i] = signalZLEMA[i];
      histogram[i] = macdLine[i] - signalZLEMA[i];
    }
  }

  return { macdLine, signalLine, histogram };
}

// ===============================================
// ❗️❗️❗️ ФУНКЦІЇ V8 (Stoch/ADX) - Видалено ❗️❗️❗️
// ===============================================

// ===============================================
// ❗️❗️❗️ ОРИГІНАЛЬНІ ФУНКЦІЇ V5 (ATR) ❗️❗️❗️
// (Залишено без змін)
// ===============================================

function smaArray(values, period) {
  /* ... (код smaArray з V8 - без змін) ... */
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

function computeATR(highs, lows, closes, period = ATR_PERIOD) {
  /* ... (код computeATR з V8 - без змін) ... */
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

// ===============================================
// ❗️❗️❗️ ГОЛОВНИЙ "ЗАПУСКАЧ" ТЕСТУ V10 ❗️❗️❗️
// ===============================================

async function main() {
  console.log("=================================================");
  console.log(`   ЗАПУСК БЕКТЕСТУ V10 (Zero Lag MACD)`);
  console.log(`   Період: ${DAYS_HISTORY} днів`);
  console.log(`   Пари: ${SYMBOLS_TO_TEST.join(", ")}`);
  console.log("=================================================");

  let totalPnL = 0;
  let totalTrades = 0;
  let totalWins = 0;
  let totalLosses = 0;

  for (const symbol of SYMBOLS_TO_TEST) {
    const result = await runSinglePairBacktest(symbol, START_BALANCE);

    console.log(`\n--- 📈 ЗВІТ V10 для: ${symbol} ---`);
    console.log(`   Загальна кількість угод: ${result.trades.length}`);
    console.log(`   Перемоги: ${result.wins}`);
    console.log(`   Збитки: ${result.losses}`);
    console.log(`   Winrate: ${result.winrate.toFixed(2)}%`);
    console.log(`   Чистий PnL (Net): ${result.pnl.toFixed(2)} USD`);
    console.log(
      `   Кінцевий баланс: ${(START_BALANCE + result.pnl).toFixed(2)} USD`
    );

    totalPnL += result.pnl;
    totalTrades += result.trades.length;
    totalWins += result.wins;
    totalLosses += result.losses;
  }

  // Загальний звіт
  const totalWinrate = totalTrades > 0 ? (totalWins / totalTrades) * 100 : 0;

  console.log("\n=================================================");
  console.log(`   📊 ЗАГАЛЬНИЙ ЗВІТ V10 (УСІ ПАРИ)`);
  console.log("=================================================");
  console.log(`   Загальна кількість угод: ${totalTrades}`);
  console.log(`   Перемоги / Збитки: ${totalWins} / ${totalLosses}`);
  console.log(`   Загальний Winrate: ${totalWinrate.toFixed(2)}%`);
  console.log(`   Загальний PnL: ${totalPnL.toFixed(2)} USD`);
  console.log(
    `   Кінцевий баланс: ${(
      START_BALANCE * SYMBOLS_TO_TEST.length +
      totalPnL
    ).toFixed(2)} USD`
  );
  console.log("=================================================");
}

// Запускаємо головну функцію
(async () => {
  try {
    await main();
  } catch (e) {
    console.error("❌ Фатальна помилка бектесту:", e);
  }
})();
