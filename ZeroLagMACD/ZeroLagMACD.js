// === Zero Lag MACD Multi-Pair Bot (Node.js) ===
// Підтримка 20 активних USDT-пар + WebSocket потік Binance Futures
// Автор: GPT-5 та досвідчений трейдер 😎

import Binance from "ccxt";
import WebSocket from "ws";
import { EMA, SMA } from "technicalindicators";
import { getActivePairs } from "./activePairsScanner.js"; // твоя функція
import { Telegraf } from "telegraf";

const TELEGRAM_BOT_TOKEN = "";
const TELEGRAM_CHAT_ID = "";

const bot = new Telegraf(TELEGRAM_BOT_TOKEN);

function sendTelegramMessage(message) {
  bot.telegram
    .sendMessage(TELEGRAM_CHAT_ID, message, { parse_mode: "Markdown" })
    .then(() => console.log("Message sent to Telegram"))
    .catch((error) => console.error("Error sending Telegram message:", error));
}

// === ПАРАМЕТРИ ===
const timeframe = "1h";
const maxHistory = 1000;
const fastLength = 12;
const slowLength = 26;
const signalLength = 9;
const useEma = true;
const useOldAlgo = false;
const trendEmaPeriod = 50;

// === СТАН ===
let closes = {};
let lastTimestamps = {};
let lastSignalType = {}; // throttle для BUY/SELL сигналів
let currentPosition = {}; // Track current position

const binance = new Binance.binance({
  enableRateLimit: true,
});

function detectDivergence(closes, macd, lookback = 60) {
  const n = Math.min(closes.length, lookback);
  const start = closes.length - n;
  const priceHighs = [],
    priceLows = [],
    macdHighs = [],
    macdLows = [];
  for (let i = start + 2; i < closes.length - 2; i++) {
    if (closes[i] > closes[i - 1] && closes[i] > closes[i + 1])
      priceHighs.push({ i, value: closes[i] });
    if (closes[i] < closes[i - 1] && closes[i] < closes[i + 1])
      priceLows.push({ i, value: closes[i] });
    if (macd[i] > macd[i - 1] && macd[i] > macd[i + 1])
      macdHighs.push({ i, value: macd[i] });
    if (macd[i] < macd[i - 1] && macd[i] < macd[i + 1])
      macdLows.push({ i, value: macd[i] });
  }
  const lpH = priceHighs.slice(-2),
    lmH = macdHighs.slice(-2),
    lpL = priceLows.slice(-2),
    lmL = macdLows.slice(-2);
  if (
    lpH.length === 2 &&
    lmH.length === 2 &&
    lpH[1].value > lpH[0].value &&
    lmH[1].value < lmH[0].value
  )
    return "bearish";
  if (
    lpL.length === 2 &&
    lmL.length === 2 &&
    lpL[1].value < lpL[0].value &&
    lmL[1].value > lmL[0].value
  )
    return "bullish";
  return null;
}

// === 1️⃣ Zero Lag MA ===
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

// === 2️⃣ Zero Lag MACD ===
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

// === 3️⃣ Завантаження історії ===
async function loadHistory(symbol) {
  try {
    console.log(
      `📥 Завантажую ${maxHistory} свічок для ${symbol} (${timeframe})...`
    );
    const ohlcv = await binance.fetchOHLCV(
      symbol,
      timeframe,
      undefined,
      maxHistory
    );
    if (!ohlcv || ohlcv.length === 0) {
      console.warn(`⚠️ Немає історії для ${symbol}`);
      return;
    }
    closes[symbol] = ohlcv.map((c) => c[4]);
    lastTimestamps[symbol] = ohlcv[ohlcv.length - 1][0];
    console.log(
      `✅ ${symbol}: ${closes[symbol].length} свічок (остання ${new Date(
        lastTimestamps[symbol]
      ).toISOString()})`
    );
  } catch (err) {
    console.error(`❌ Помилка історії ${symbol}:`, err.message);
  }
}

// async function confirmOnLowerTF(symbol, expectedDirection) {
//   // 'BUY'|'SELL'
//   try {
//     const ohlcv = await binance.fetchOHLCV(symbol, "15m", undefined, 50); // last 50 15m
//     const closes15 = ohlcv.map((c) => c[4]);
//     const { macd: m15, signal: s15 } = computeZeroLagMACDandSignal(closes15);
//     if (m15.length < 2) return false;
//     const prev = m15.at(-2),
//       last = m15.at(-1),
//       prevS = s15.at(-2),
//       lastS = s15.at(-1);
//     if (expectedDirection === "BUY") return prev < prevS && last > lastS;
//     else return prev > prevS && last < lastS;
//   } catch {
//     return false;
//   }
// }

function normalizeSymbol(symbol) {
  return symbol.replace(":USDT", "");
}

// === 4️⃣ Запуск WebSocket для монети ===
function startWebSocket(symbol) {
  const wsSymbol = normalizeSymbol(symbol).replace("/", "").toLowerCase();
  const url = `wss://fstream.binance.com/ws/${wsSymbol}@kline_${timeframe}`;
  const ws = new WebSocket(url);

  ws.on("open", () => console.log(`🔗 WS підключено ${symbol} (${timeframe})`));

  ws.on("message", async (msg) => {
    try {
      const data = JSON.parse(msg);
      const k = data.k;
      const close = parseFloat(k.c);
      const candleStart = k.t;

      if (!closes[symbol]) closes[symbol] = [];

      if (!lastTimestamps[symbol]) lastTimestamps[symbol] = candleStart;
      else if (candleStart !== lastTimestamps[symbol]) {
        closes[symbol].push(close);
        lastTimestamps[symbol] = candleStart;
      } else {
        closes[symbol][closes[symbol].length - 1] = close;
      }

      if (closes[symbol].length > maxHistory)
        closes[symbol] = closes[symbol].slice(-maxHistory);

      // лише після закриття свічки
      if (k.x === true && closes[symbol].length >= slowLength * 3) {
        const { macd, signal } = computeZeroLagMACDandSignal(closes[symbol]);
        if (macd.length < 2 || signal.length < 2) return;

        const divergence = detectDivergence(closes[symbol], macd);

        if (divergence === "bearish" && currentPosition[symbol] === "long") {
          sendTelegramMessage(
            `⚠️ Вихід з LONG через bearish divergence @ ${close}`
          );
          console.log(`⚠️ Вихід з LONG через bearish divergence @ ${close}`);
          currentPosition[symbol] = null;
        }

        if (divergence === "bullish" && currentPosition[symbol] === "short") {
          sendTelegramMessage(
            `⚠️ Вихід з SHORT через bullish divergence @ ${close}`
          );
          console.log(`⚠️ Вихід з SHORT через bullish divergence @ ${close}`);
          currentPosition[symbol] = null;
        }

        const prevMacd = macd.at(-2);
        const lastMacd = macd.at(-1);
        const prevSignal = signal.at(-2);
        const lastSignal = signal.at(-1);

        const diff = Math.abs(lastMacd - lastSignal);
        if (diff < 0.0002) return; // слабкий сигнал

        const emaTrend = EMA.calculate({
          period: trendEmaPeriod,
          values: closes[symbol],
        });
        const lastEma = emaTrend.at(-1);
        const diffEma = Math.abs(close - lastEma) / lastEma;
        if (diffEma < 0.002) return; // ціна занадто близько

        // confirm on lower TF
        // const confirmed = await confirmOnLowerTF(
        //   symbol,
        //   lastMacd > lastSignal ? "BUY" : "SELL"
        // );
        // if (!confirmed) return;

        if (lastMacd > lastSignal && prevMacd < prevSignal) {
          if (lastSignalType[symbol] !== "BUY") {
            sendTelegramMessage(
              `⚡ BUY ${symbol} @ ${close.toFixed(
                4
              )} (${new Date().toLocaleTimeString()})`
            );
            console.log(
              `⚡ BUY ${symbol} @ ${close.toFixed(
                4
              )} (${new Date().toLocaleTimeString()})`
            );
            lastSignalType[symbol] = "BUY";
            currentPosition[symbol] = "long"; // Update current position
          }
        } else if (lastMacd < lastSignal && prevMacd > prevSignal) {
          if (lastSignalType[symbol] !== "SELL") {
            sendTelegramMessage(
              `⚡ SELL ${symbol} @ ${close.toFixed(
                4
              )} (${new Date().toLocaleTimeString()})`
            );
            console.log(
              `⚡ SELL ${symbol} @ ${close.toFixed(
                4
              )} (${new Date().toLocaleTimeString()})`
            );
            lastSignalType[symbol] = "SELL";
            currentPosition[symbol] = "short"; // Update current position
          }
        }
      }
    } catch (err) {
      console.error(`❌ WS error ${symbol}:`, err.message);
    }
  });

  ws.on("close", () => console.log(`🔌 WS закрито ${symbol}`));
  ws.on("error", (err) => console.error(`⚠️ WS ${symbol}:`, err.message));
}

// === 5️⃣ Головний запуск ===
(async () => {
  console.log("🚀 Старт ZeroLag MACD бота...");
  const activePairs = await getActivePairs(binance); // повертає ~20 топ-пар

  for (const pair of activePairs) {
    const symbol = pair.symbol || pair;
    await loadHistory(symbol);
    startWebSocket(symbol);
    await new Promise((res) => setTimeout(res, 300)); // затримка 0.3с між підключеннями
  }

  console.log(
    `✅ Успішно запущено ${activePairs.length} потоків (${timeframe})`
  );
})();
