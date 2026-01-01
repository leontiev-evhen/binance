// backtest_scalp.js
// Скрипт для перевірки стратегії Keltner Channel Mean Reversion (KCMR)
// Таймфрейм: 1m

import ccxt from "ccxt";
import {
  computeEMA,
  computeATR,
  computeRSI,
  computeADX,
} from "../indicators_v36.js";

export const SYMBOLS_TO_TRADE = [
  "BTC/USDT",
  "ETH/USDT",
  "BNB/USDT",
  "SOL/USDT",
  "XRP/USDT",

  // Volatile Layer 1s & Movers
  "SUI/USDT",
  "APT/USDT",
  "AVAX/USDT",
  "NEAR/USDT",
  "ADA/USDT",

  // Layer 2s (Good Mean Reversion)
  "OP/USDT",
  "ARB/USDT",
  "MATIC/USDT",

  // DeFi & Infrastructure
  "LINK/USDT",
  "UNI/USDT",
  "AAVE/USDT",
  "ATOM/USDT",
  "FIL/USDT",

  // Volatile/Meme (Scalper favorites)
  "DOGE/USDT",
  "LTC/USDT",
];

// --- Налаштування Стратегії ---
const CONFIG = {
  SYMBOL: "SUI/USDT", // Спробуйте волатильні пари: SUI, DOGE, SOL, APT
  TIMEFRAME: "1m",
  LIMIT_CANDLES: 5000, // Кількість свічок для аналізу (~3.5 днів)

  // Параметри Індикаторів
  KC_PERIOD: 20,
  KC_MULTIPLIER: 2.0, // Ширина каналу (Standard: 2.0)
  ATR_PERIOD: 10,
  RSI_PERIOD: 14,
  ADX_PERIOD: 14,

  // Фільтри Входу
  RSI_OVERBOUGHT: 70,
  RSI_OVERSOLD: 30,
  ADX_MAX_THRESHOLD: 25, // Ми хочемо флет/рейндж, а не сильний тренд

  // Управління Ризиком
  SL_ATR_MULT: 1.5, // Стоп-лосс відстань в ATR
  TP_TYPE: "MEAN", // "MEAN" (центр каналу) або "FIXED" (фіксований RR)
  FEE: 0.0005, // 0.05% комісія (Binance Futures Standard Taker)
  LEVERAGE: 1, // Для симуляції PnL (x1)
  CAPITAL: 100, // Стартовий депозит
};

async function fetchHistoricalData(symbol, timeframe, limit) {
  const exchange = new ccxt.binance();
  console.log(`🔄 Завантаження ${limit} свічок для ${symbol}...`);

  let allCandles = [];
  let since = undefined;

  // CCXT зазвичай віддає макс 1000 свічок за раз, робимо пагінацію
  while (allCandles.length < limit) {
    const fetchAmount = Math.min(1000, limit - allCandles.length);
    // Для отримання "останніх" N свічок, краще йти назад, але CCXT простіше йти вперед.
    // Тут ми просто беремо останні доступні через пагінацію від "тепер" назад - це складно.
    // Простіший варіант для бектесту: взяти останні 1000.
    // АБО: FetchOHLCV без 'since' повертає останні.
    // Для >1000 треба робити цикл з since.

    // Спрощення: Завантажимо останні 1500 (максимум для 1 запиту на деяких біржах)
    // або зробимо розумну пагінацію.

    const candles = await exchange.fetchOHLCV(symbol, timeframe, since, 1000);
    if (!candles.length) break;

    allCandles = allCandles.concat(candles);
    const lastTime = candles[candles.length - 1][0];
    since = lastTime + 60000; // +1 хвилина

    if (allCandles.length >= limit) break;
    // Запобіжник нескінченного циклу, якщо даних немає
    if (Date.now() - lastTime < 60000 * 10) break;
  }

  // Оскільки ми йшли з початку, нам треба взяти ОСТАННІ N
  // Але fetchOHLCV(undefined) дає найновіші.
  // Давайте просто візьмемо останні 1000 для швидкості тесту,
  // або реалізуємо "fetchCandlesRange" з минулого коду, якщо треба більше.

  // Використаємо логіку з минулого бота для точності, але тут спростимо:
  // Беремо просто 1000 останніх для швидкого тесту.
  return allCandles;
}

function backtest(symbol) {
  // Оскільки fetch - асинхронний, обгорнемо в IIFE
  (async () => {
    const candles = await fetchHistoricalData(
      symbol,
      CONFIG.TIMEFRAME,
      CONFIG.LIMIT_CANDLES
    );
    console.log(
      `📊 Отримано ${candles.length} свічок. Розрахунок індикаторів...`
    );

    const highs = candles.map((c) => c[2]);
    const lows = candles.map((c) => c[3]);
    const closes = candles.map((c) => c[4]);

    // 1. Розрахунок Індикаторів
    const ema20 = computeEMA(closes, CONFIG.KC_PERIOD);
    const atr10 = computeATR(highs, lows, closes, CONFIG.ATR_PERIOD); // Для KC
    const atr14 = computeATR(highs, lows, closes, 14); // Для SL (зазвичай 14)
    const rsi = computeRSI(closes, CONFIG.RSI_PERIOD);
    const adx = computeADX(highs, lows, closes, CONFIG.ADX_PERIOD);

    let balance = CONFIG.CAPITAL;
    let trades = [];
    let activeTrade = null;
    let maxDrawdown = 0;
    let peakBalance = CONFIG.CAPITAL;

    // 2. Цикл Симуляції (починаємо з 50-ї свічки, щоб прогріти індикатори)
    for (let i = 50; i < candles.length - 1; i++) {
      const timestamp = candles[i][0];
      const open = candles[i][1];
      const high = candles[i][2];
      const low = candles[i][3];
      const close = candles[i][4];

      // Оновлюємо Max Drawdown
      if (balance > peakBalance) peakBalance = balance;
      const dd = ((peakBalance - balance) / peakBalance) * 100;
      if (dd > maxDrawdown) maxDrawdown = dd;

      // --- ЛОГІКА ЗАКРИТТЯ УГОДИ (Перевіряємо на поточній свічці High/Low) ---
      if (activeTrade) {
        let exitPrice = null;
        let pnl = 0;
        let reason = "";

        // Перевірка SL та TP
        // Важливо: Перевіряємо, що спрацювало раніше. У рамках 1 свічки це гадання,
        // але консервативно вважаємо: якщо свічка зачіпає SL, то це SL.

        if (activeTrade.side === "long") {
          if (low <= activeTrade.sl) {
            exitPrice = activeTrade.sl; // Slippage не враховуємо тут для простоти, або додамо фікс
            reason = "SL";
          } else if (high >= activeTrade.tp) {
            exitPrice = activeTrade.tp;
            reason = "TP";
          }
        } else {
          // short
          if (high >= activeTrade.sl) {
            exitPrice = activeTrade.sl;
            reason = "SL";
          } else if (low <= activeTrade.tp) {
            exitPrice = activeTrade.tp;
            reason = "TP";
          }
        }

        // Якщо вихід відбувся
        if (exitPrice) {
          // Розрахунок PnL
          const grossPnlPerc =
            activeTrade.side === "long"
              ? (exitPrice - activeTrade.entry) / activeTrade.entry
              : (activeTrade.entry - exitPrice) / activeTrade.entry;

          // PnL = Margin * Pnl% - (EntryFee + ExitFee)
          // Припускаємо, що ми інвестуємо весь баланс (або фіксовану частину)
          const tradeSize = balance; // Compounding
          const commission = tradeSize * CONFIG.FEE * 2; // Вхід + Вихід
          const profit = tradeSize * grossPnlPerc - commission;

          balance += profit;

          trades.push({
            type: reason === "TP" ? "WIN" : "LOSS",
            side: activeTrade.side,
            entry: activeTrade.entry,
            exit: exitPrice,
            pnl: profit,
            pnlPerc: (grossPnlPerc * 100).toFixed(2) + "%",
            time: new Date(timestamp).toISOString(),
          });

          activeTrade = null;
          continue; // Угода закрита, чекаємо наступної свічки для входу
        }
      }

      // --- ЛОГІКА ВХОДУ (На закритті поточної свічки для наступної) ---
      if (!activeTrade) {
        // Дані для прийняття рішення (на момент закриття [i])
        const currentEMA = ema20[i];
        const currentATR_KC = atr10[i];
        const currentATR_SL = atr14[i];
        const currentRSI = rsi[i];
        const currentADX = adx[i];

        if (!currentEMA || !currentATR_KC || !currentRSI || !currentADX)
          continue;

        const upperBand = currentEMA + currentATR_KC * CONFIG.KC_MULTIPLIER;
        const lowerBand = currentEMA - currentATR_KC * CONFIG.KC_MULTIPLIER;

        // Умови
        const isRange = currentADX < CONFIG.ADX_MAX_THRESHOLD;

        // LONG
        if (close < lowerBand && currentRSI < CONFIG.RSI_OVERSOLD && isRange) {
          const entryPrice = close; // Входимо по закриттю (або Open[i+1])
          const sl = entryPrice - currentATR_SL * CONFIG.SL_ATR_MULT;
          const tp = currentEMA; // Повернення до середнього

          // Risk/Reward check (опціонально)
          if ((tp - entryPrice) / (entryPrice - sl) < 0.5) continue; // Фільтр поганих RR

          activeTrade = { side: "long", entry: entryPrice, sl, tp, index: i };
        }
        // SHORT
        else if (
          close > upperBand &&
          currentRSI > CONFIG.RSI_OVERBOUGHT &&
          isRange
        ) {
          const entryPrice = close;
          const sl = entryPrice + currentATR_SL * CONFIG.SL_ATR_MULT;
          const tp = currentEMA;

          if ((entryPrice - tp) / (sl - entryPrice) < 0.5) continue;

          activeTrade = { side: "short", entry: entryPrice, sl, tp, index: i };
        }
      }
    }

    // --- ЗВІТ ---
    const wins = trades.filter((t) => t.type === "WIN").length;
    const losses = trades.filter((t) => t.type === "LOSS").length;
    const totalTrades = trades.length;
    const winRate =
      totalTrades > 0 ? ((wins / totalTrades) * 100).toFixed(2) : 0;

    console.log("\n============== РЕЗУЛЬТАТИ БЕКТЕСТУ ==============");
    console.log(
      `Пара: ${symbol} | Таймфрейм: ${CONFIG.TIMEFRAME} | Свічок: ${candles.length}`
    );
    console.log(`Початковий баланс: $${CONFIG.CAPITAL}`);
    console.log(`Кінцевий баланс:   $${balance.toFixed(2)}`);
    console.log(
      `Чистий прибуток:   $${(balance - CONFIG.CAPITAL).toFixed(2)} (${(
        ((balance - CONFIG.CAPITAL) / CONFIG.CAPITAL) *
        100
      ).toFixed(2)}%)`
    );
    console.log("-------------------------------------------------");
    console.log(`Всього угод: ${totalTrades}`);
    console.log(`Wins: ${wins} | Losses: ${losses}`);
    console.log(`Win Rate: ${winRate}%`);
    console.log(`Max Drawdown: ${maxDrawdown.toFixed(2)}%`);
    console.log("=================================================\n");

    // // Показати останні 5 угод
    // if (trades.length > 0) {
    //   console.log("Останні 5 угод:");
    //   console.table(trades.slice(-5));
    // }
  })();
}

SYMBOLS_TO_TRADE.forEach((symbol) => {
  backtest(symbol);
});
