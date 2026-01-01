// backtest.js
// Тест Zero Lag MACD на історичних даних Binance

import Binance from "ccxt";
import { EMA, SMA } from "technicalindicators";

// === ПАРАМЕТРИ ===
const symbol = "XVS/USDT";
const timeframe = "1h"; // 5m, 15m, 1h, 4h, 1d
const maxHistory = 1000;

// === ІНДИКАТОР ===
const fastLength = 12;
const slowLength = 26;
const signalLength = 9;
const useEma = true;
const useOldAlgo = false;

// === PAPER TRADING ===
let balance = 100;
const tradeSizeUsd = 2;
let position = null;
let tradeId = 0;
let trades = [];

// === ZeroLagMA ===
function zeroLagMA(values, period, useEma = true) {
  const ma1 = useEma
    ? EMA.calculate({ period, values })
    : SMA.calculate({ period, values });
  if (ma1.length < period) return [];
  const ma2 = useEma
    ? EMA.calculate({ period, values: ma1 })
    : SMA.calculate({ period, values: ma1 });

  const res = [];
  const offset = ma1.length - ma2.length;
  for (let i = 0; i < ma2.length; i++) {
    const idx = i + offset;
    res.push(2 * ma1[idx] - ma2[i]);
  }
  return res;
}

// === MACD ===
function computeZeroLagMACDandSignal(closesArr) {
  const fast = zeroLagMA(closesArr, fastLength, useEma);
  const slow = zeroLagMA(closesArr, slowLength, useEma);
  const minLen = Math.min(fast.length, slow.length);
  if (minLen <= signalLength) return { macd: [], signal: [] };

  const fastAligned = fast.slice(-minLen);
  const slowAligned = slow.slice(-minLen);
  const macd = fastAligned.map((v, i) => v - slowAligned[i]);

  if (useOldAlgo) {
    const s = SMA.calculate({ period: signalLength, values: macd });
    const offset = macd.length - s.length;
    return { macd: macd.slice(offset), signal: s };
  } else {
    const ema1 = EMA.calculate({ period: signalLength, values: macd });
    const ema2 = EMA.calculate({ period: signalLength, values: ema1 });
    const offset = ema1.length - ema2.length;
    const signal = ema2.map((v, i) => 2 * ema1[i + offset] - v);
    const macdOffset = macd.length - signal.length;
    return { macd: macd.slice(macdOffset), signal };
  }
}

// === PAPER TRADING ЛОГІКА ===
function enterLong(price, time) {
  if (position) return;
  const usd = Math.min(tradeSizeUsd, balance);
  if (usd <= 0) return;
  const size = usd / price;
  balance -= usd;
  position = { side: "long", entry: price, size, openTime: time };
  tradeId++;
}

function closePosition(price, time) {
  if (!position) return;
  const pnl = position.size * (price - position.entry);
  balance += position.size * price;
  trades.push({
    id: tradeId,
    entry: position.entry,
    exit: price,
    pnl,
    openTime: position.openTime,
    closeTime: time,
  });
  position = null;
}

// === BACKTEST ===
async function runBacktest() {
  const binance = new Binance.binance();
  const ohlcv = await binance.fetchOHLCV(symbol, timeframe, undefined, maxHistory);
  const closes = ohlcv.map((c) => c[4]);

  for (let i = slowLength * 3; i < closes.length; i++) {
    const slice = closes.slice(0, i + 1);
    const { macd, signal } = computeZeroLagMACDandSignal(slice);
    if (macd.length < 2 || signal.length < 2) continue;

    const prevMacd = macd.at(-2);
    const lastMacd = macd.at(-1);
    const prevSignal = signal.at(-2);
    const lastSignal = signal.at(-1);
    const close = slice.at(-1);
    const time = ohlcv[i][0];

    const diff = Math.abs(lastMacd - lastSignal);
    if (diff < 0.0002) continue;

    const emaTrend = EMA.calculate({ period: 50, values: slice });
    const lastEma = emaTrend.at(-1);

    if (lastMacd > lastSignal && close < lastEma) continue;
    if (lastMacd < lastSignal && close > lastEma) continue;

    if (prevMacd < prevSignal && lastMacd > lastSignal) {
      enterLong(close, time);
    } else if (prevMacd > prevSignal && lastMacd < prevSignal) {
      closePosition(close, time);
    }
  }

  // Якщо залишилась відкрита позиція
  if (position) closePosition(closes.at(-1), ohlcv.at(-1)[0]);

  const profit = trades.reduce((a, t) => a + t.pnl, 0);
  console.log("📊 === BACKTEST RESULT ===");
  console.log(`🔹 Trades: ${trades.length}`);
  console.log(`💰 Net PnL: ${profit.toFixed(2)} USD`);
  console.log(`🏦 Final Balance: ${balance.toFixed(2)} USD`);
  console.log(`📈 Winrate: ${(
    (trades.filter((t) => t.pnl > 0).length / trades.length) * 100
  ).toFixed(1)}%`);
}

// === Запуск ===
runBacktest().catch(console.error);
