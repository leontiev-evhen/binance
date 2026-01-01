// stochScanner.js
// Stochastic scanner for top-20 USDT futures pairs.
// Warmup via REST + live alerts via Binance Futures WS (1h).
// Sends Telegram messages on signals: K/D cross, OB/OS breakouts, middle cross.
import "dotenv/config";
import ccxt from "ccxt";
import WebSocket from "ws";
// import { SMA } from "technicalindicators";
import { Telegraf } from "telegraf";
import { getActivePairs } from "./activePairsScanner.js"; // must return futures pairs; see earlier

// ---- Config ----
const TIMEFRAME = "1h";
const MAX_HISTORY = 1000; // warmup
const MIN_VOLUME_USD = 2_000_000; // ignore low-liq pairs
const COOLDOWN_MS = 1000 * 60 * 60 * 4; // 4 hours cooldown per symbol

// Stochastic params (match Pine defaults in your snippet)
const periodK = 14;
const smoothK = 3;
const periodD = 3;
const obLevel = 80;
const osLevel = 20;
//const showHistogram = false; // unused in alerts, kept for parity

// telegram from env
const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const TELEGRAM_CHAT_ID = process.env.TELEGRAM_CHAT_ID;

if (!TELEGRAM_BOT_TOKEN || !TELEGRAM_CHAT_ID) {
  console.error("Set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID in env");
  process.exit(1);
}

const bot = new Telegraf(TELEGRAM_BOT_TOKEN);
async function sendTelegramMessage(text) {
  try {
    await bot.telegram.sendMessage(TELEGRAM_CHAT_ID, text, {
      parse_mode: "Markdown",
    });
    console.log("Telegram:", text);
  } catch (e) {
    console.error("Telegram send error:", e.message || e);
  }
}

// ccxt futures instance
const binance = new ccxt.binance({
  enableRateLimit: true,
  options: { defaultType: "future" }, // USDT-M futures
});

// Global state per symbol
const state = {}; // state[symbol] = { highs:[], lows:[], closes:[], lastTimestamp, lastSignalType, lastSignalAt }

// ---------- Utilities ----------
function normalizeSymbol(sym) {
  // accepts "ADA/USDT:USDT" or "ADA/USDT" etc -> "ADA/USDT"
  return sym.replace(/:USDT$/i, "");
}

function wsSymbolFromPair(sym) {
  return normalizeSymbol(sym).replace("/", "").toLowerCase();
}

// compute raw %K series: rawK[i] = (close - lowestLow(periodK))/(highestHigh(periodK)-lowestLow)*100
function computeRawK(highs, lows, closes, period) {
  const raw = [];
  for (let i = 0; i < closes.length; i++) {
    if (i < period - 1) {
      raw.push(NaN);
      continue;
    }
    let hh = -Infinity,
      ll = Infinity;
    for (let j = i - period + 1; j <= i; j++) {
      if (highs[j] > hh) hh = highs[j];
      if (lows[j] < ll) ll = lows[j];
    }
    const denom = hh - ll;
    raw.push(denom === 0 ? 0 : ((closes[i] - ll) / denom) * 100);
  }
  return raw;
}

// SMA smoothing wrapper returns array aligned with input (NaN for entries with insufficient data)
function smoothArray(values, period) {
  if (!values || values.length < period) return values.map(() => NaN);
  const valid = values.map((v) => (isFinite(v) ? v : NaN));
  const res = Array(valid.length).fill(NaN);
  let sum = 0;

  for (let i = 0; i < valid.length; i++) {
    const val = valid[i];
    if (isFinite(val)) sum += val;

    if (i >= period) {
      const old = valid[i - period];
      if (isFinite(old)) sum -= old;
    }

    if (i >= period - 1) {
      res[i] = sum / period;
    }
  }

  return res;
}

// compute %K (smoothed) and %D
function computeStochastic(highs, lows, closes) {
  const rawK = computeRawK(highs, lows, closes, periodK); // raw %K
  const kSmoothed = smoothArray(rawK, smoothK); // %K smoothed
  const d = smoothArray(kSmoothed, periodD); // %D = SMA(%K, periodD)
  return { k: kSmoothed, d };
}

// check crossover: returns 'bull' if K crossed above D on last bar, 'bear' if crossed below, else null
function detectCrossover(kArr, dArr) {
  if (!kArr || !dArr) return null;
  const n = kArr.length;
  if (n < 2) return null;
  const kPrev = kArr[n - 2],
    kLast = kArr[n - 1];
  const dPrev = dArr[n - 2],
    dLast = dArr[n - 1];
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

// overbought/oversold breakout detection (k crossing OB/OS level)
function detectBreakout(kArr) {
  const n = kArr.length;
  if (n < 2) return null;
  const prev = kArr[n - 2],
    last = kArr[n - 1];
  if (!isFinite(prev) || !isFinite(last)) return null;
  if (prev < obLevel && last >= obLevel) return "obreak"; // breakout into overbought
  if (prev > osLevel && last <= osLevel) return "osbreak"; // breakout into oversold
  return null;
}

// middle line cross (50)
function detectMiddleCross(kArr) {
  const n = kArr.length;
  if (n < 2) return null;
  const prev = kArr[n - 2],
    last = kArr[n - 1];
  if (!isFinite(prev) || !isFinite(last)) return null;
  if (prev <= 50 && last > 50) return "midUp";
  if (prev >= 50 && last < 50) return "midDown";
  return null;
}

// ---------- Load history for one symbol ----------
async function loadHistoryFor(symbol) {
  const norm = normalizeSymbol(symbol);
  try {
    const ohlcv = await binance.fetchOHLCV(
      norm,
      TIMEFRAME,
      undefined,
      MAX_HISTORY
    );
    if (!ohlcv || ohlcv.length === 0) {
      console.warn(`No OHLCV for ${norm}`);
      return false;
    }
    const highs = ohlcv.map((r) => r[2]);
    const lows = ohlcv.map((r) => r[3]);
    const closes = ohlcv.map((r) => r[4]);
    state[symbol] = {
      highs,
      lows,
      closes,
      lastTimestamp: ohlcv[ohlcv.length - 1][0],
      lastSignalType: null,
      lastSignalAt: 0,
    };
    console.log(`Warmup ${symbol}: ${closes.length} candles`);
    return true;
  } catch (e) {
    console.error(`Error loadHistory ${symbol}:`, e.message || e);
    return false;
  }
}

// ---------- Start WS for symbol ----------
function startWSfor(symbol) {
  const wsSym = wsSymbolFromPair(symbol);
  const url = `wss://fstream.binance.com/ws/${wsSym}@kline_${TIMEFRAME}`;
  const ws = new WebSocket(url);

  ws.on("open", () => console.log(`WS open ${symbol}`));
  ws.on("error", (err) =>
    console.error(`WS error ${symbol}:`, err.message || err)
  );
  ws.on("close", () => console.log(`WS closed ${symbol}`));

  ws.on("message", async (msg) => {
    try {
      const data = JSON.parse(msg.toString());
      const k = data.k;
      const close = parseFloat(k.c);
      const high = parseFloat(k.h);
      const low = parseFloat(k.l);
      const candleStart = k.t;
      const closed = k.x === true;

      if (!state[symbol]) {
        // safety: initialize empty if not warmed
        state[symbol] = {
          highs: [],
          lows: [],
          closes: [],
          lastTimestamp: candleStart,
          lastSignalType: null,
          lastSignalAt: 0,
        };
      }

      const s = state[symbol];

      // update arrays
      if (!s.lastTimestamp) {
        s.highs.push(high);
        s.lows.push(low);
        s.closes.push(close);
        s.lastTimestamp = candleStart;
      } else if (candleStart !== s.lastTimestamp) {
        // new candle -> push
        s.highs.push(high);
        s.lows.push(low);
        s.closes.push(close);
        s.lastTimestamp = candleStart;
      } else {
        // still current candle -> replace last
        if (s.closes.length === 0) {
          s.highs.push(high);
          s.lows.push(low);
          s.closes.push(close);
        } else {
          s.highs[s.highs.length - 1] = high;
          s.lows[s.lows.length - 1] = low;
          s.closes[s.closes.length - 1] = close;
        }
      }

      // cap history
      if (s.closes.length > MAX_HISTORY) {
        s.highs = s.highs.slice(-MAX_HISTORY);
        s.lows = s.lows.slice(-MAX_HISTORY);
        s.closes = s.closes.slice(-MAX_HISTORY);
      }

      // act only on closed candles (you asked for confirmed signals)
      if (!closed) return;

      // quick liquidity check (use cached ticker if desired)
      let ticker;
      try {
        ticker = await binance.fetchTicker(normalizeSymbol(symbol));
      } catch {
        ticker = null;
      }
      const vol = ticker ? ticker.quoteVolume || 0 : 0;
      if (vol < MIN_VOLUME_USD) {
        // console.log(`skip ${symbol} low vol ${vol}`);
        return;
      }

      // compute stochastic
      const { k: Karr, d: Darr } = computeStochastic(s.highs, s.lows, s.closes);
      const n = Karr.length;
      if (n < Math.max(periodK + smoothK, periodD + smoothK)) return;

      const cross = detectCrossover(Karr, Darr);
      const breakout = detectBreakout(Karr);
      const mid = detectMiddleCross(Karr);

      // cooldown: avoid same-type alerts too often
      const now = Date.now();
      if (s.lastSignalAt && now - s.lastSignalAt < COOLDOWN_MS) {
        // still cooling down
        // but we may still want to notify on opposite extreme (optional)
      }

      // Compose messages and apply throttle: only send if lastSignalType different or cooldown expired.
      function canSend(type) {
        if (!s.lastSignalType) return true;
        if (s.lastSignalType !== type) return true;
        return now - s.lastSignalAt > COOLDOWN_MS;
      }

      // prioritize crossovers, then breakouts, then middle cross
      if (cross === "bull" && canSend("BUY")) {
        const msg = `🟢💰 *STOCH BUY* ${symbol}\nK: ${Karr.at(-1).toFixed(
          2
        )} D: ${Darr.at(-1).toFixed(
          2
        )}\n${TIMEFRAME} closed @ ${close}\n(Vol24h: ${vol.toFixed(0)})`;
        await sendTelegramMessage(msg);
        s.lastSignalType = "BUY";
        s.lastSignalAt = now;
        return;
      }
      if (cross === "bear" && canSend("SELL")) {
        const msg = `🔴💰 *STOCH SELL* ${symbol}\nK: ${Karr.at(-1).toFixed(
          2
        )} D: ${Darr.at(-1).toFixed(
          2
        )}\n${TIMEFRAME} closed @ ${close}\n(Vol24h: ${vol.toFixed(0)})`;
        await sendTelegramMessage(msg);
        s.lastSignalType = "SELL";
        s.lastSignalAt = now;
        return;
      }

      if (breakout === "obreak" && canSend("OB")) {
        const msg = `🔺 *Stoch Overbought Breakout* ${symbol}\nK: ${Karr.at(
          -1
        ).toFixed(2)} >= ${obLevel}\n${TIMEFRAME} closed @ ${close}`;
        await sendTelegramMessage(msg);
        s.lastSignalType = "OB";
        s.lastSignalAt = now;
        return;
      }

      if (breakout === "osbreak" && canSend("OS")) {
        const msg = `🔻 *Stoch Oversold Breakout* ${symbol}\nK: ${Karr.at(
          -1
        ).toFixed(2)} <= ${osLevel}\n${TIMEFRAME} closed @ ${close}`;
        await sendTelegramMessage(msg);
        s.lastSignalType = "OS";
        s.lastSignalAt = now;
        return;
      }

      if (mid === "midUp" && canSend("MID_UP")) {
        const msg = `➡️ *Stoch Middle Up* ${symbol}\nK crossed above 50 -> ${close}`;
        await sendTelegramMessage(msg);
        s.lastSignalType = "MID_UP";
        s.lastSignalAt = now;
        return;
      }
      if (mid === "midDown" && canSend("MID_DOWN")) {
        const msg = `➡️ *Stoch Middle Down* ${symbol}\nK crossed below 50 -> ${close}`;
        await sendTelegramMessage(msg);
        s.lastSignalType = "MID_DOWN";
        s.lastSignalAt = now;
        return;
      }
    } catch (e) {
      console.error("WS processing error", e.message || e);
    }
  });
}

// ---------- Main ----------
(async () => {
  console.log("Starting Stochastic scanner...");
  const active = await getActivePairs(binance); // must accept binance if designed so
  if (!active || active.length === 0) {
    console.error("No active pairs");
    process.exit(1);
  }

  // sequential warmup + start ws
  for (const p of active.slice(0, 20)) {
    const sym = p.symbol || p;
    const ok = await loadHistoryFor(sym);
    if (ok) {
      startWSfor(sym);
      // small gap to avoid hitting connection/rate limits
      await new Promise((res) => setTimeout(res, 300));
    } else {
      console.warn(`Skipping WS for ${sym} due to missing history`);
    }
  }

  console.log("Scanner started for", active.length, "pairs");
})();
