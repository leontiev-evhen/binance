// bot_manager_v64_fortress.js
// 🏆 V64: FORTRESS EDITION
// Architect: Decoupled Loops (Fast Strategy / Slow Data)
// Features: Circuit Breaker, Flash Crash Protection, Spread Sanity, Full History

import ccxt from "ccxt";
import fs from "fs/promises";
import path from "path";
import {
  computeATR,
  computeRSI,
  computeADX,
  computeBollingerBands,
  computeOBV,
  computeOBV_Momentum,
} from "./indicators_v36.js";
import {
  SYMBOLS_TO_TRADE,
  STRATEGY_CONSTANTS,
  TRADE_SETTINGS,
  TIMING_SETTINGS,
  LOG_LEVEL,
  // SCANNER_SETTINGS,
} from "./config_v36.js";

const LEDGER_FILE = path.resolve("./paper_positions_v64.json");
const LEDGER_TEMP_FILE = LEDGER_FILE + ".tmp";

// --- SAFETY CONFIG ---
const MAX_QUEUE = 200;
const MAX_OP_RETRIES = 3;
const MAX_HISTORY_LEN = 100; // Keep last 100 trades
const CIRCUIT_BREAKER_DRAWDOWN = 0.1; // 10% drawdown stops trading
const MAX_ALLOWED_SPREAD = 0.003; // 0.3%
const MAX_VWAP_SLIPPAGE = 0.02; // 2% max deviation from top of book

let exchange;
let ledger = {
  meta: {
    balance: TRADE_SETTINGS.PAPER_TRADE_START_BALANCE,
    highWatermark: TRADE_SETTINGS.PAPER_TRADE_START_BALANCE,
    circuitBreakerTripped: false,
    lastMonitorTime: null,
    cooldowns: {},
    consecutiveLosses: {},
  },
  positions: {},
  history: [],
};

// Locks
const symbolBusyForOpen = {};
const symbolBusyForExit = {};
const pendingOpenRequests = new Set();
const pendingCloseRequests = new Set();

// Cache (Decoupled)
let globalCache = {
  tickers: {},
  orderBooks: {}, // Now explicitly managed
  candles: {},
  indicators: {},
  serverTime: null,
};

// State
let isSavingLedger = false;
let needSaveAfter = false;
const pendingLedgerOps = [];
let isLedgerWorkerActive = false;
let shouldStop = false;
let isScanning = false;
const signalLogCooldowns = {};

let supportedSymbols = [];

// --- Utils ---
const log = (level, message, ...args) => {
  if (level <= LOG_LEVEL)
    console.log(`[${new Date().toISOString()}] [${level}]`, message, ...args);
};

const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

async function withRetry(fn, retries = 2, baseDelay = 300) {
  for (let i = 0; i <= retries; i++) {
    try {
      return await fn();
    } catch (e) {
      if (i === retries) throw e;
      await sleep(baseDelay * Math.pow(2, i));
    }
  }
}

// --- Ledger System ---
async function loadLedger() {
  try {
    try {
      await fs.access(LEDGER_TEMP_FILE);
      await fs.rename(LEDGER_TEMP_FILE, LEDGER_FILE);
    } catch {
      log(2, "No temp ledger file found, continuing...");
    }
    const raw = await fs.readFile(LEDGER_FILE, "utf8");
    ledger = JSON.parse(raw);

    // Init new fields if missing
    if (!ledger.history) ledger.history = [];
    if (!ledger.meta.highWatermark)
      ledger.meta.highWatermark = ledger.meta.balance;

    const safeLevel =
      ledger.meta.highWatermark * (1 - CIRCUIT_BREAKER_DRAWDOWN);

    if (ledger.meta.circuitBreakerTripped && ledger.meta.balance >= safeLevel) {
      log(
        1,
        `⚠️ Circuit Breaker Reset! Balance ($${ledger.meta.balance}) is healthy again.`
      );
      ledger.meta.circuitBreakerTripped = false;
      await saveLedger();
    }

    log(
      1,
      `Ledger Loaded. Balance: $${ledger.meta.balance.toFixed(
        2
      )} (HW: $${ledger.meta.highWatermark.toFixed(2)})`
    );
  } catch (e) {
    if (e.code === "ENOENT") {
      log(1, "Creating New Ledger for V64.");
      ledger.meta.lastMonitorTime = Date.now();
      await saveLedger();
    } else {
      log(4, "CRITICAL: Failed to load ledger", e);
      process.exit(1);
    }
  }
}

async function saveLedger() {
  if (isSavingLedger) {
    needSaveAfter = true;
    return;
  }
  isSavingLedger = true;
  try {
    // 1. Рахуємо Total Equity (Вільний баланс + Маржа в угодах)
    let totalLockedMargin = 0;
    for (const key in ledger.positions) {
      totalLockedMargin += ledger.positions[key].marginLocked;
    }
    const totalEquity = ledger.meta.balance + totalLockedMargin;

    // 2. Оновлюємо High Watermark на основі Equity
    if (totalEquity > ledger.meta.highWatermark) {
      ledger.meta.highWatermark = totalEquity;
    }

    // 3. Перевіряємо Circuit Breaker (Тепер правильно: по Equity)
    // Якщо Equity впало нижче 90% від максимуму - стоп.
    if (
      totalEquity <
      ledger.meta.highWatermark * (1 - CIRCUIT_BREAKER_DRAWDOWN)
    ) {
      if (!ledger.meta.circuitBreakerTripped) {
        log(
          1,
          `🛑 CIRCUIT BREAKER TRIPPED! Equity ($${totalEquity.toFixed(
            2
          )}) dropped below safe level.`
        );
        ledger.meta.circuitBreakerTripped = true;
      }
    } else {
      // Авто-відновлення: якщо Equity відновилося - знімаємо блокування
      if (ledger.meta.circuitBreakerTripped) {
        log(1, `✅ Circuit Breaker Recovered. Trading resumed.`);
        ledger.meta.circuitBreakerTripped = false;
      }
    }

    await fs.writeFile(LEDGER_TEMP_FILE, JSON.stringify(ledger, null, 2));
    await fs.rename(LEDGER_TEMP_FILE, LEDGER_FILE);
  } catch (e) {
    log(4, "Save Error:", e);
  } finally {
    isSavingLedger = false;
    if (needSaveAfter) {
      needSaveAfter = false;
      saveLedger().catch((e) => log(4, "saveLedger retry failed", e));
    }
  }
}

async function startLedgerWorker() {
  if (isLedgerWorkerActive) return;
  isLedgerWorkerActive = true;
  while (!shouldStop || pendingLedgerOps.length > 0) {
    const op = pendingLedgerOps.shift();
    if (!op) {
      if (shouldStop) break;
      await sleep(10);
      continue;
    }

    let success = false;
    try {
      await op.execute();
      success = true;
    } catch (e) {
      log(4, `Worker Fail (${op.symbol}): ${e.message}`);
      op.retryCount++;
      if (op.retryCount <= MAX_OP_RETRIES) {
        pendingLedgerOps.unshift(op);
        await sleep(100);
      }
    } finally {
      if (op.symbol && (success || op.retryCount > MAX_OP_RETRIES)) {
        if (op.type === "OPEN") pendingOpenRequests.delete(op.symbol);
        if (op.type === "CLOSE") pendingCloseRequests.delete(op.symbol);
      }
    }
  }
  isLedgerWorkerActive = false;
}

function enqueueLedgerOperation(fn, symbol = null, type = "GENERAL") {
  if (shouldStop) return false;
  if (pendingLedgerOps.length >= MAX_QUEUE) {
    log(3, `⚠️ Queue full. Rejecting ${type} for ${symbol}`);
    return false;
  }
  pendingLedgerOps.push({ execute: fn, retryCount: 0, symbol, type });
  return true;
}

function initializeExchange() {
  exchange = new ccxt.binance({
    enableRateLimit: true,
    options: { defaultType: TRADE_SETTINGS.PAPER_TRADE_MODE },
  });
}

// ====================================================================
// 🛠️ VWAP EXECUTION (Hardened)
// ====================================================================

function calculateVWAP(orderBook, side, amount) {
  // Safety check for empty book
  if (!orderBook.asks.length || !orderBook.bids.length) return null;

  const levels = side === "buy" ? orderBook.asks : orderBook.bids;
  const bestPrice =
    side === "buy" ? orderBook.asks[0][0] : orderBook.bids[0][0];

  let remaining = amount;
  let totalCost = 0;
  let filled = 0;
  const tolerance = amount * 0.001;

  for (let i = 0; i < levels.length; i++) {
    const price = levels[i][0];
    const size = levels[i][1];

    // VWAP Sanity Check relative to Top of Book
    if (Math.abs(price - bestPrice) / bestPrice > MAX_VWAP_SLIPPAGE) {
      // Price is deviating too much (Flash wick?), stop filling
      break;
    }

    const take = Math.min(remaining, size);
    totalCost += take * price;
    remaining -= take;
    filled += take;
    if (remaining <= tolerance) break;
  }

  if (filled === 0) return null;
  if (remaining > amount * 0.05) {
    log(3, `⚠️ VWAP fill failed: only filled ${(filled / amount) * 100}%`);
    return null;
  }

  return totalCost / filled;
}

// ====================================================================
// 🕵️ SCANNER V3.1 (Smart Filters: Spread, Active, Volume)
// ====================================================================

async function fetchDynamicSymbols() {
  if (isScanning) return supportedSymbols;
  isScanning = true;
  log(1, "🕵️ SCANNER V4.1: Searching for stable & liquid pairs...");

  try {
    const markets = await withRetry(() => exchange.loadMarkets(), 2, 500);
    const tickers = await withRetry(() => exchange.fetchTickers(), 2, 500);

    // ⚙️ НАЛАШТУВАННЯ ФІЛЬТРІВ (Safe Mode)
    const MIN_QUOTE_VOLUME = 80_000_000; // Підняли до $50M (було 30M) - прибирає сміття
    const MIN_DAYS_LISTED = 14; // 2 тижні життя мінімум
    const MAX_SPREAD = 0.002; // Спред макс 0.2%
    const MAX_DAILY_RANGE = 0.2; // ⛔️ НОВЕ: Якщо High-Low > 20%, монета занадто істерична
    const MAX_MARKDEV = 0.01; // Відхилення Mark Price 1%
    const TOP_N = 20; // Беремо ТОП-15 (менше, але якісніше)

    let candidates = [];
    const now = Date.now();

    for (const symbol in tickers) {
      try {
        // 1. Базові перевірки
        if (!symbol.includes("/USDT")) continue;
        const parts = symbol.split("/");
        if (parts.length < 2 || !parts[1].startsWith("USDT")) continue;

        const ticker = tickers[symbol];
        const market = markets[symbol];
        if (!ticker || !market || market.active === false) continue;

        // 2. Listing Age (Захист від нових лістингів)
        if (market.info) {
          const onboardCandidates = [
            market.info.onboardDate,
            market.info.listingDate,
            market.info.listed_at,
            market.info.openDate,
            market.info.launchTime,
            market.info.listingTimestamp,
          ];
          const onboardRaw = onboardCandidates.find(
            (x) => x !== undefined && x !== null
          );
          if (onboardRaw) {
            let onboardTime = parseInt(onboardRaw);
            // Fix для секунд vs мілісекунд
            if (onboardTime < 1e11) onboardTime *= 1000;
            if (now - onboardTime < MIN_DAYS_LISTED * 86400000) continue;
          }
        }

        // 3. Liquidity Filter (Найважливіше)
        const quoteVol =
          ticker.quoteVolume || ticker.baseVolume * ticker.last || 0;
        if (quoteVol < MIN_QUOTE_VOLUME) continue;

        // 4. Spread Sanity
        if (ticker.ask && ticker.bid) {
          const spread = (ticker.ask - ticker.bid) / ticker.bid;
          if (spread > MAX_SPREAD) continue;
        }

        // 5. Mark Price Protection
        if (ticker.info && ticker.info.markPrice) {
          const markPrice = parseFloat(ticker.info.markPrice);
          if (isFinite(markPrice) && ticker.last) {
            const dev = Math.abs(ticker.last - markPrice) / markPrice;
            if (dev > MAX_MARKDEV) continue;
          }
        }

        // 6. ⛔️ НОВЕ: Volatility Stability Filter
        // Ми не хочемо монети, які літають на 40% за день. Це смерть для розворотів.
        const dayHigh = ticker.high;
        const dayLow = ticker.low;
        if (dayHigh && dayLow && ticker.last) {
          const dailyRange = (dayHigh - dayLow) / ticker.last;

          // Якщо монета пройшла більше 20% діапазону за добу - пропускаємо
          if (dailyRange > MAX_DAILY_RANGE) {
            // log(4, `[${symbol}] Skip: Too volatile (${(dailyRange*100).toFixed(1)}%)`);
            continue;
          }
        }

        // 7. Збір кандидатів (Без CHANGE!)
        candidates.push({ symbol, volume: quoteVol });
      } catch {
        continue;
      }
    }

    if (candidates.length === 0) return SYMBOLS_TO_TRADE;

    // 8. Сортування ТІЛЬКИ за об'ємом (Liquidity King)
    // Ми прибрали WEIGHT_CHG. Тепер ми шукаємо найліквідніші, а не "найпамповіші".
    candidates.sort((a, b) => b.volume - a.volume);

    const topPairs = candidates.slice(0, TOP_N).map((c) => c.symbol);
    if (!topPairs.includes("BTC/USDT:USDT")) {
      topPairs.push("BTC/USDT:USDT");
    }

    log(
      1,
      `Scanner V4.1 selected ${topPairs.length} stable pairs (MaxVol Sort).`
    );
    return topPairs.length > 0 ? topPairs : SYMBOLS_TO_TRADE;
  } catch (e) {
    log(3, `❌ SCANNER ERROR: ${e.message}`);
    return SYMBOLS_TO_TRADE;
  } finally {
    isScanning = false;
  }
}

// ====================================================================
// 🧠 STRATEGY & PARAMS
// ====================================================================

function getBTCMarketState(cache) {
  const btcKey = Object.keys(cache.indicators).find((k) => k.includes("BTC"));
  const btc = cache.indicators[btcKey];

  if (!btc) return { btcCrashing: false, btcPumping: false };

  const closes = btc.closes;
  const len = closes.length;
  if (len < 5) return { btcCrashing: false, btcPumping: false };

  const last = closes[len - 1];
  const prev = closes[len - 2];

  // 1. Momentum Check
  const change15m = (last - prev) / prev;

  // ⚠️ ЗМІНА: Знизив поріг з 0.6% до 0.5%, щоб реагувати раніше
  let btcCrashing = change15m < -0.005;
  let btcPumping = change15m > +0.005;

  // 2. Volatility Check (ATR Spike > 0.8%)
  const atr = btc.atr10?.[len - 1] ?? 0;
  const atrSpike = atr > last * 0.008;

  if (atrSpike) {
    // Якщо волатильність шалена, ми реагуємо навіть на менший рух
    if (change15m < -0.003) btcCrashing = true; // Якщо падаємо > 0.3% при величезному ATR
    if (change15m > +0.003) btcPumping = true; // Якщо ростемо > 0.3% при величезному ATR
  }

  return { btcCrashing, btcPumping };
}

function generateSignalV64SmartBB(symbol, cache) {
  const ind = cache.indicators[symbol];
  const ticker = cache.tickers[symbol];

  // 1. BTC PROTECTION
  const { btcCrashing, btcPumping } = getBTCMarketState(cache);

  if (!ind || !ticker) return null;

  const {
    opens,
    closes,
    high,
    low,
    atr10,
    rsi,
    adx,
    bbLower,
    bbUpper,
    obvRaw,
  } = ind;
  const len = closes?.length || 0;

  if (len < STRATEGY_CONSTANTS.DIV_LOOKBACK_CANDLES + 8) return null;

  const i = len - 1;
  const pivot = i - 1;
  const confirm = i;

  if (!isFinite(atr10?.[i]) || !isFinite(rsi?.[pivot]) || !isFinite(adx?.[i]))
    return null;

  // ---- Helpers ----
  function isPivotLow(idx) {
    if (idx <= 0 || idx >= len - 1) return false;
    return low[idx] < low[idx - 1] && low[idx] < low[idx + 1];
  }
  function isPivotHigh(idx) {
    if (idx <= 0 || idx >= len - 1) return false;
    return high[idx] > high[idx - 1] && high[idx] > high[idx + 1];
  }

  // BB context & squeeze
  const bbL = bbLower?.[pivot];
  const bbU = bbUpper?.[pivot];
  if (bbL == null || bbU == null) return null;

  const middle = (bbU + bbL) / 2;
  const bbWidth = (bbU - bbL) / middle;

  const SQUEEZE_THRESHOLD = 0.012;
  if (bbWidth < SQUEEZE_THRESHOLD) return null;

  const bbTol = atr10[pivot] * 0.2;
  const priceBelowLower = low[pivot] <= bbL + bbTol;
  const priceAboveUpper = high[pivot] >= bbU - bbTol;

  if (!priceBelowLower && !priceAboveUpper) return null;

  // ---- Sweep detection ----
  function isSweepLow(idx, depth = 6) {
    const start = Math.max(0, idx - depth);
    const prevMin = Math.min(...low.slice(start, idx));
    return low[idx] < prevMin;
  }
  function isSweepHigh(idx, depth = 6) {
    const start = Math.max(0, idx - depth);
    const prevMax = Math.max(...high.slice(start, idx));
    return high[idx] > prevMax;
  }

  // ---- OBV velocity ----
  const obv = obvRaw || [];
  function obvVelocity(idx, dt = 3) {
    if (!obv || obv.length <= idx || idx - dt < 0) return 0;
    return obv[idx] - obv[idx - dt];
  }

  // ---- ADX weakening ----
  const adxNow = adx[i] ?? 0;
  const adxPrev = adx[i - 1] ?? adxNow;
  const adxPrev2 = adx[i - 2] ?? adxPrev;
  const adxWeakening = adxPrev2 > adxPrev && adxPrev > adxNow && adxPrev2 > 25;

  // ---- RSI swing divergence ----
  function findRSISwingDivergence(side) {
    const lookback = STRATEGY_CONSTANTS.DIV_LOOKBACK_CANDLES;
    const currentRSI = rsi[pivot];
    if (side === "long" && currentRSI > 45) return { found: false };
    if (side === "short" && currentRSI < 55) return { found: false };

    const currentExtreme = side === "long" ? low[pivot] : high[pivot];

    for (let k = 2; k <= lookback; k++) {
      const prevIdx = pivot - k;
      if (prevIdx <= 1) continue;

      if (side === "long" && isPivotLow(prevIdx)) {
        if (currentExtreme <= low[prevIdx] && currentRSI > rsi[prevIdx]) {
          return { found: true, prevIdx };
        }
      }
      if (side === "short" && isPivotHigh(prevIdx)) {
        if (currentExtreme >= high[prevIdx] && currentRSI < rsi[prevIdx]) {
          return { found: true, prevIdx };
        }
      }
    }
    return { found: false };
  }

  let score = 0;
  const reasons = {
    sweep: false,
    strongRSIDiv: false,
    weakRSIDiv: false,
    pinbar: false,
    adxWeakening: false,
    obvVel: false,
  };

  const openC = opens[confirm];
  const closeC = closes[confirm];
  const highC = high[confirm];
  const lowC = low[confirm];
  const body = Math.abs(closeC - openC);
  const totalRange = highC - lowC;
  const validRange = totalRange > ticker.last * 0.0005;

  const lowerWick = Math.min(openC, closeC) - lowC;
  const upperWick = highC - Math.max(openC, closeC);

  const isPinbarLong =
    validRange &&
    lowerWick > Math.max(1.5 * body, 0) &&
    lowerWick > totalRange * 0.15;
  const isPinbarShort =
    validRange &&
    upperWick > Math.max(1.5 * body, 0) &&
    upperWick > totalRange * 0.15;

  // ==========================
  // 🐂 LONG EVALUATION
  // ==========================
  if (priceBelowLower && isPivotLow(pivot)) {
    if (btcCrashing) return null; // BTC Protection

    reasons.bbSide = "long";

    if (isSweepLow(pivot, 6)) {
      score += 2;
      reasons.sweep = true;
    }

    const rdiv = findRSISwingDivergence("long");
    if (rdiv.found) {
      const rDiff = rsi[pivot] - rsi[rdiv.prevIdx];
      if (rDiff >= 5) {
        score += 2;
        reasons.strongRSIDiv = true;
      } else {
        score += 1;
        reasons.weakRSIDiv = true;
      }
    } else if (rsi[pivot] < 30) {
      score += 1;
    }

    const isGreen = closeC > openC;
    if (isPinbarLong || isGreen) {
      score += 1;
      reasons.pinbar = true;
    }
    if (obvVelocity(pivot, 3) > 0) {
      score += 1;
      reasons.obvVel = true;
    }
    if (adxWeakening) {
      score += 1;
      reasons.adxWeakening = true;
    }

    if (score >= 3 && rsi[pivot] < STRATEGY_CONSTANTS.RSI_LOW_THRESHOLD) {
      const atrNow = atr10[i] || 0;
      const look = 50;
      const atrList = atr10
        .slice(Math.max(0, i - look + 1), i + 1)
        .filter((v) => isFinite(v) && v > 0);
      const atrSMA = atrList.length
        ? atrList.reduce((a, b) => a + b, 0) / atrList.length
        : atrNow || 1;
      const atrRatio = atrNow / Math.max(1e-8, atrSMA);

      let slMult = STRATEGY_CONSTANTS.SL_ATR_MULT;
      let tpMult = STRATEGY_CONSTANTS.TP_ATR_MULT;

      // ✅ CORRECT CONSERVATIVE LOGIC
      if (atrRatio < 0.9) {
        slMult = Math.max(1.5, slMult * 1.1);
        tpMult = Math.min(2.2, tpMult * 1.05);
      } else if (atrRatio > 1.2) {
        slMult = Math.max(1.1, slMult * 0.85);
        tpMult = Math.min(1.8, tpMult * 0.9);
      }

      return { side: "long", atr: atrNow, score, slMult, tpMult, reasons };
    }
  }

  // ==========================
  // 🐻 SHORT EVALUATION
  // ==========================
  else if (priceAboveUpper && isPivotHigh(pivot)) {
    if (btcPumping) return null; // BTC Protection

    reasons.bbSide = "short";

    if (isSweepHigh(pivot, 6)) {
      score += 2;
      reasons.sweep = true;
    }

    const rdiv = findRSISwingDivergence("short");
    if (rdiv.found) {
      const rDiff = rsi[rdiv.prevIdx] - rsi[pivot];
      if (rDiff >= 5) {
        score += 2;
        reasons.strongRSIDiv = true;
      } else {
        score += 1;
        reasons.weakRSIDiv = true;
      }
    } else if (rsi[pivot] > 70) {
      score += 1;
    }

    const isRed = closeC < openC;
    if (isPinbarShort || isRed) {
      score += 1;
      reasons.pinbar = true;
    }
    if (obvVelocity(pivot, 3) < 0) {
      score += 1;
      reasons.obvVel = true;
    }
    if (adxWeakening) {
      score += 1;
      reasons.adxWeakening = true;
    }

    if (score >= 3 && rsi[pivot] > STRATEGY_CONSTANTS.RSI_HIGH_THRESHOLD) {
      const atrNow = atr10[i] || 0;
      const look = 50;
      const atrList = atr10
        .slice(Math.max(0, i - look + 1), i + 1)
        .filter((v) => isFinite(v) && v > 0);
      const atrSMA = atrList.length
        ? atrList.reduce((a, b) => a + b, 0) / atrList.length
        : atrNow || 1;
      const atrRatio = atrNow / Math.max(1e-8, atrSMA);

      let slMult = STRATEGY_CONSTANTS.SL_ATR_MULT;
      let tpMult = STRATEGY_CONSTANTS.TP_ATR_MULT;

      if (atrRatio < 0.9) {
        // Low Volatility: "Тиха вода"
        slMult = Math.max(1.5, slMult * 1.1);
        tpMult = Math.min(2.2, tpMult * 1.05); // Обмежуємо TP
      } else if (atrRatio > 1.2) {
        // High Volatility: "Шторм"
        slMult = Math.max(1.1, slMult * 0.85);
        tpMult = Math.min(1.8, tpMult * 0.9);
      }

      return { side: "short", atr: atrNow, score, slMult, tpMult, reasons };
    }
  }

  return null;
}

// function checkSignals(symbol, cache) {
//   const ind = cache.indicators[symbol];
//   if (!ind) return null;

//   // --- A. GLOBAL PROTECTION ---
//   const ticker = cache.tickers[symbol];
//   const assetType = classifyAssetAuto(ticker);
//   const { btcCrashing, btcPumping } = getBTCMarketState(cache);

//   // 1. Якщо BTC падає, ми відфільтровуємо всі "Ризикові" активи.
//   // Bluechip (ETH, SOL) залишаємо, але будемо обережні.
//   if (btcCrashing && assetType === "risky") return null;
//   if (btcPumping && assetType === "risky") return null; // Для шортів

//   const {
//     opens,
//     closes,
//     high,
//     low,
//     atr10,
//     rsi,
//     adx,
//     bbLower,
//     bbUpper,
//     //obvRaw,
//     //obvMomentum,
//   } = ind;
//   const len = closes.length;

//   // Базові перевірки
//   if (len < STRATEGY_CONSTANTS.DIV_LOOKBACK_CANDLES + 5) return null;

//   const i = len - 1; // Поточна закрита свічка
//   const pivotCandle = i - 1;
//   const confirmCandle = i; // Свічка підтвердження

//   if (
//     bbLower[pivotCandle] === undefined ||
//     bbUpper[pivotCandle] === undefined ||
//     atr10[i] === undefined ||
//     rsi[pivotCandle] === undefined
//     //obvRaw[pivotCandle] === undefined ||
//     //obvRaw[confirmCandle] === undefined ||
//     //obvMomentum[confirmCandle] === undefined
//   ) {
//     return null;
//   }
//   if (adx[i] > STRATEGY_CONSTANTS.ADX_MAX_THRESHOLD) return null;

//   // Pivot Helper
//   function isPivotLow(idx) {
//     return low[idx] < low[idx - 1] && low[idx] < low[idx + 1];
//   }
//   function isPivotHigh(idx) {
//     return high[idx] > high[idx - 1] && high[idx] > high[idx + 1];
//   }

//   const openC = opens[confirmCandle];
//   const closeC = closes[confirmCandle];
//   const highC = high[confirmCandle]; // Треба для SHORT (верхня тінь)
//   const lowC = low[confirmCandle];

//   // --- LONG ---
//   if (isPivotLow(pivotCandle)) {
//     // 1. BTC Protection: Якщо BTC крашиться, забороняємо Лонг навіть для Bluechip
//     if (btcCrashing) return null;
//     // ✅ ЗМІНА: Збільшили допуск до 0.2 ATR (було 0.1)
//     // Це дозволить ловити входи, які трохи не дійшли до лінії
//     const bbTolerance = atr10[pivotCandle] * 0.2;
//     const isNearLowerBB =
//       low[pivotCandle] <= bbLower[pivotCandle] + bbTolerance;

//     if (!isNearLowerBB) return null;
//     // 🔥 ОПТИМІЗОВАНИЙ ФІЛЬТР OBV (LONG) 🔥

//     // // A. Динаміка розвороту:
//     // // Імпульс на підтвердженні має бути вищим, ніж на дні.
//     // // Це означає, що покупці почали тиснути.
//     // if (obvMomentum[confirmCandle] <= obvMomentum[pivotCandle]) return null;

//     // // B. "Тут і зараз":
//     // // Імпульс поточної свічки (i) не має падати порівняно з попередньою (confirm).
//     // // Якщо він падає прямо зараз — значить відскок захлинувся.
//     // if (obvMomentum[i] < obvMomentum[confirmCandle]) return null;
//     const isGreen = closeC > openC;

//     // Рахуємо тінь і тіло
//     const bodySize = Math.abs(closeC - openC);

//     // Нижня тінь = (Нижня точка тіла) - (Лоу свічки)
//     const lowerWick = Math.min(openC, closeC) - lowC;

//     // Пінбар = Тінь мінімум в 2 рази більша за тіло.
//     // (Для Доджі bodySize=0, тому будь-яка тінь > 0 зарахується як Пінбар - це ОК)
//     const isPinbar = lowerWick > bodySize * 2;

//     // 3. ФІЛЬТР:
//     // Якщо свічка ЧЕРВОНА (тиск продавців) І це НЕ відкуп (немає тіні) -> ПРОПУСК
//     if (!isGreen && !isPinbar) {
//       // log(3, `Skip Long: Bearish candle (Body: ${bodySize}, Wick: ${lowerWick})`);
//       return null;
//     }

//     // RSI Divergence (Залишаємо <= для Double Bottom)
//     if (rsi[pivotCandle] < STRATEGY_CONSTANTS.RSI_LOW_THRESHOLD) {
//       const currentLow = low[pivotCandle];
//       for (let k = 2; k <= STRATEGY_CONSTANTS.DIV_LOOKBACK_CANDLES; k++) {
//         const prevIdx = pivotCandle - k;
//         if (prevIdx < 0) continue;

//         if (isPivotLow(prevIdx)) {
//           if (currentLow <= low[prevIdx] && rsi[pivotCandle] > rsi[prevIdx]) {
//             return { side: "long", atr: atr10[i] };
//           }
//         }
//       }
//     }
//   }

//   // --- SHORT ---
//   if (isPivotHigh(pivotCandle)) {
//     // 1. BTC Protection: Якщо BTC пампиться, шортити не можна
//     if (btcPumping) return null;
//     // ✅ ЗМІНА: 0.2 ATR
//     const bbTolerance = atr10[pivotCandle] * 0.2;
//     const isNearUpperBB =
//       high[pivotCandle] >= bbUpper[pivotCandle] - bbTolerance;

//     if (!isNearUpperBB) return null;

//     // // 🔥 ОПТИМІЗОВАНИЙ ФІЛЬТР OBV (SHORT) 🔥

//     // // A. Динаміка розвороту:
//     // // Імпульс має падати (продавці тиснуть сильніше, ніж на піку).
//     // if (obvMomentum[confirmCandle] >= obvMomentum[pivotCandle]) return null;

//     // // B. "Тут і зараз":
//     // // Імпульс поточної свічки не має рости.
//     // if (obvMomentum[i] > obvMomentum[confirmCandle]) return null;

//     const isRed = closeC < openC;

//     const bodySize = Math.abs(closeC - openC);

//     // Верхня тінь = (Хай свічки) - (Верхня точка тіла)
//     const upperWick = highC - Math.max(openC, closeC);

//     const isPinbar = upperWick > bodySize * 2;

//     // 3. ФІЛЬТР:
//     // Якщо свічка ЗЕЛЕНА (тиск покупців) І це НЕ розворот (немає тіні зверху) -> ПРОПУСК
//     if (!isRed && !isPinbar) {
//       return null;
//     }

//     // RSI Divergence
//     if (rsi[pivotCandle] > STRATEGY_CONSTANTS.RSI_HIGH_THRESHOLD) {
//       const currentHigh = high[pivotCandle];
//       for (let k = 2; k <= STRATEGY_CONSTANTS.DIV_LOOKBACK_CANDLES; k++) {
//         const prevIdx = pivotCandle - k;
//         if (prevIdx < 0) continue;

//         if (isPivotHigh(prevIdx)) {
//           if (currentHigh >= high[prevIdx] && rsi[pivotCandle] < rsi[prevIdx]) {
//             return { side: "short", atr: atr10[i] };
//           }
//         }
//       }
//     }
//   }

//   return null;
// }

function calculateTradeParams(symbol, signalInfo, executionPrice, market) {
  if (!Number.isFinite(executionPrice) || executionPrice <= 0) return null;

  const {
    // SL_ATR_MULT,
    // TP_ATR_MULT,
    RISK_PER_TRADE,
    MIN_RR_RATIO,
    MAX_MARGIN_PER_TRADE_PERCENT,
  } = STRATEGY_CONSTANTS;

  const slMult = signalInfo.slMult ?? STRATEGY_CONSTANTS.SL_ATR_MULT;
  const tpMult = signalInfo.tpMult ?? STRATEGY_CONSTANTS.TP_ATR_MULT;

  const slDist = signalInfo.atr * slMult;
  const tpDist = signalInfo.atr * tpMult;

  // const slDist = signalInfo.atr * SL_ATR_MULT;
  // const tpDist = signalInfo.atr * TP_ATR_MULT;

  let slPrice =
    signalInfo.side === "long"
      ? executionPrice - slDist
      : executionPrice + slDist;
  let tpPrice =
    signalInfo.side === "long"
      ? executionPrice + tpDist
      : executionPrice - tpDist;

  const potentialLoss = Math.abs(executionPrice - slPrice);
  const potentialProfit = Math.abs(executionPrice - tpPrice);

  if (potentialLoss === 0 || potentialProfit / potentialLoss < MIN_RR_RATIO)
    return null;

  const balance = ledger.meta.balance;
  const qtyBasedOnRisk = (balance * RISK_PER_TRADE) / potentialLoss;
  const qtyBasedOnMargin =
    (balance * MAX_MARGIN_PER_TRADE_PERCENT * TRADE_SETTINGS.LEVERAGE) /
    executionPrice;

  let qty = Math.min(qtyBasedOnRisk, qtyBasedOnMargin);
  qty = parseFloat(exchange.amountToPrecision(symbol, qty));

  const minAmt = market.limits?.amount?.min || 0;
  const maxAmt = market.limits?.amount?.max || Infinity;

  if (qty < minAmt) return null;
  if (qty > maxAmt) qty = maxAmt; // Clamp to max

  const notional = qty * executionPrice;
  const minCost = market.limits?.cost?.min || 5;
  const maxNotional = market.limits?.market?.max || market.limits?.cost?.max;

  if (qty <= 0 || notional < minCost) return null;

  if (maxNotional && notional > maxNotional) {
    log(3, `[${symbol}] Skip: exceeds max notional ${maxNotional}`);
    return null;
  }

  const marginReq = notional / TRADE_SETTINGS.LEVERAGE;
  if (marginReq > balance) return null;

  return {
    entryPrice: executionPrice,
    qty,
    initialSL: slPrice,
    tp1: tpPrice,
    marginReq,
    _display: { sl: slPrice, tp: tpPrice, qty: qty },
  };
}

function processSymbol(symbol) {
  const now = Date.now();
  // 1. Перевірки блокування
  if (ledger.meta.circuitBreakerTripped) {
    // log(2, `Circuit Breaker is tripped. Skipping new entries.`);
    return;
  }
  if (symbolBusyForOpen[symbol] && symbolBusyForOpen[symbol] > now) {
    log(4, `[${symbol}] Skip: Symbol Busy For Open`);
    return;
  }
  if (pendingCloseRequests.has(symbol)) {
    log(4, `[${symbol}] Skip: Pending Close Request`);
    return;
  }
  if (ledger.positions[symbol]) {
    log(4, `[${symbol}] Skip: Already in Position`);
    return;
  }
  if ((ledger.meta.cooldowns[symbol] || 0) > now) {
    log(4, `[${symbol}] Skip: In Cooldown Period`);
    return;
  }
  if (pendingOpenRequests.has(symbol)) {
    log(4, `[${symbol}] Skip: Pending Open Request`);
    return;
  }

  const activeCount = Object.keys(ledger.positions).length;
  const pendingCount = pendingOpenRequests.size;

  if (activeCount + pendingCount >= TRADE_SETTINGS.MAX_OPEN_POSITIONS) {
    log(
      3,
      `Max open positions reached (${TRADE_SETTINGS.MAX_OPEN_POSITIONS}). Skipping new entries.`
    );
    return;
  }

  // 2. Отримання даних
  const ticker = globalCache.tickers[symbol];
  if (!ticker) {
    log(3, `[${symbol}] Skip: No Ticker Data`);
    return;
  }

  // 3. Mark Price Protection
  if (ticker.info && ticker.info.markPrice) {
    const lastPrice = ticker.last;
    const markPrice = parseFloat(ticker.info.markPrice);
    const deviation = Math.abs(lastPrice - markPrice) / markPrice;
    if (deviation > 0.01) {
      log(3, `[${symbol}] Skip: Mark Price Deviation`);
      return;
    }
  }

  // 4. Пошук сигналу
  const signal = generateSignalV64SmartBB(symbol, globalCache);
  if (!signal) {
    log(4, `[${symbol}] No signal, ${globalCache}`);
    return;
  }

  const lastLogTime = signalLogCooldowns[symbol] || 0;
  // 5 хвилин тиші (300000 мс) для одного й того ж символу
  const LOG_SILENCE_MS = 5 * 60 * 1000;

  // Логуємо, тільки якщо пройшло більше 5 хвилин
  if (now - lastLogTime > LOG_SILENCE_MS) {
    log(
      1,
      `💡 [${symbol}] SIGNAL ${signal.side} score=${
        signal.score
      } reasons=${JSON.stringify(signal.reasons)}`
    );

    // Оновлюємо час останнього логу
    signalLogCooldowns[symbol] = now;
  }

  symbolBusyForOpen[symbol] = now + 2000;

  exchange
    .fetchOrderBook(symbol, 20)
    .then((ob) => {
      // 5. Перевірки OrderBook
      if (
        !ob ||
        !ob.timestamp ||
        Date.now() - ob.timestamp > TRADE_SETTINGS.STALE_OB_TOLERANCE_MS
      ) {
        log(3, `[${symbol}] ⚠️ Skip: OrderBook Stale`);
        return;
      }

      // 6. Перевірка Спреду
      const bestBid = ob.bids[0][0];
      const bestAsk = ob.asks[0][0];
      const spread = (bestAsk - bestBid) / bestBid;
      if (spread > MAX_ALLOWED_SPREAD) {
        log(
          3,
          `[${symbol}] ⚠️ Skip: High Spread ${(spread * 100).toFixed(2)}%`
        );
        return;
      }

      const market = exchange.markets[symbol];
      if (!market) {
        log(3, `[${symbol}] ⚠️ Skip: Market Data Missing`);
        return;
      }

      const approxQty =
        (ledger.meta.balance * STRATEGY_CONSTANTS.RISK_PER_TRADE) /
        (signal.atr * STRATEGY_CONSTANTS.SL_ATR_MULT);
      const side = signal.side === "long" ? "buy" : "sell";

      // 7. Розрахунок VWAP (попередній)
      let execPrice = calculateVWAP(ob, side, approxQty);
      if (!execPrice) {
        log(3, `[${symbol}] ⚠️ Skip: VWAP Liquidity failed`);
        return;
      }

      // 8. Розрахунок параметрів угоди
      let params = calculateTradeParams(symbol, signal, execPrice, market);
      if (!params) {
        log(3, `[${symbol}] ⚠️ Skip: Trade Params Failed (MinCost/Risk)`);
        return;
      }

      // 9. Фінальний VWAP (точний)
      const finalExecPrice = calculateVWAP(ob, side, params.qty);
      if (!finalExecPrice) return;
      params.entryPrice = finalExecPrice;

      pendingOpenRequests.add(symbol);

      const queued = enqueueLedgerOperation(
        async () => {
          // Подвійна перевірка всередині воркера (щоб уникнути Race Condition)
          if (ledger.meta.balance < params.marginReq) return;
          if (ledger.positions[symbol] || pendingCloseRequests.has(symbol))
            return;

          const currentPositions = Object.keys(ledger.positions).length;
          if (currentPositions >= TRADE_SETTINGS.MAX_OPEN_POSITIONS) {
            log(
              2,
              `⚠️ [${symbol}] Gatekeeper: Max positions reached (${currentPositions}). Cancel open.`
            );
            return;
          }

          log(
            1,
            `[${symbol}] 🚀 OPEN ${signal.side.toUpperCase()} VWAP: ${params.entryPrice.toFixed(
              4
            )}`
          );

          // Запис у Ledger
          ledger.positions[symbol] = {
            side: signal.side,
            qty: params.qty,
            entryPrice: params.entryPrice,
            sl: params.initialSL,
            tp: params.tp1,
            marginLocked: params.marginReq,
            leverage: TRADE_SETTINGS.LEVERAGE,
            startTime: Date.now(),
            feeRate: market.fees?.taker || 0.0005,
            _display: params._display,
          };

          ledger.meta.balance -= params.marginReq;
          await saveLedger();
        },
        symbol,
        "OPEN"
      );

      // Якщо черга переповнена - знімаємо блокування і ставимо кулдаун
      if (!queued) {
        pendingOpenRequests.delete(symbol);
        ledger.meta.cooldowns[symbol] = Date.now() + 10000;
      }
      // =========================================================
    })
    .catch((e) => {
      log(4, `[${symbol}] Process Error: ${e.message}`);
    });
}

function monitorSymbol(symbol) {
  const pos = ledger.positions[symbol];
  if (!pos) return;

  // 1. Блокування та перевірки
  if (symbolBusyForExit[symbol] && symbolBusyForExit[symbol] > Date.now())
    return;
  if (pendingCloseRequests.has(symbol)) return;

  const now = Date.now();
  let shouldExit = false;
  let exitReason = null;

  // 2. Тайм-аут угоди
  if (now - pos.startTime > TRADE_SETTINGS.MAX_TRADE_DURATION_MS) {
    shouldExit = true;
    exitReason = "TIMEOUT";
  }

  // 3. Отримання даних
  let ticker = globalCache.tickers[symbol];

  if (
    ticker &&
    now - ticker.timestamp < TRADE_SETTINGS.STALE_TICKER_TOLERANCE_MS
  ) {
    const currentPrice = ticker.last; // ✅ Використовуємо ТІЛЬКИ last

    // --- 🛡️ SMART RISK MANAGEMENT BLOCK ---
    if (!shouldExit && currentPrice) {
      const distTotal = Math.abs(pos.tp - pos.entryPrice);
      const distCurrent = Math.abs(currentPrice - pos.entryPrice);

      // Перевіряємо, чи ми взагалі в плюсі
      const isProfit =
        (pos.side === "long" && currentPrice > pos.entryPrice) ||
        (pos.side === "short" && currentPrice < pos.entryPrice);

      if (distTotal > 1e-10 && isProfit) {
        const progress = distCurrent / distTotal; // 0.0 ... 1.0 (прогрес до цілі)

        // 🅰️ STEP 1: BREAKEVEN (40%)
        // Якщо пройшли 40%, ставимо стоп в нуль (+комісія)
        if (
          progress >= 0.4 &&
          !pos.isBreakevenActive &&
          !pos.isTrailingActive
        ) {
          log(
            1,
            `🛡️ [${symbol}] Price moved 40% to TP. Moving SL to Breakeven!`
          );

          const feeBuffer = pos.entryPrice * 0.002; // 0.2% запас на комісію
          if (pos.side === "long") pos.sl = pos.entryPrice + feeBuffer;
          else pos.sl = pos.entryPrice - feeBuffer;

          pos.isBreakevenActive = true;
          ledger.positions[symbol] = pos;
          enqueueLedgerOperation(
            async () => await saveLedger(),
            symbol,
            "UPDATE_SL"
          );
        }

        // 🅱️ STEP 2: TRAILING PROFIT (70%)
        // Якщо пройшли 70%, підтягуємо стоп, щоб гарантувати 20% профіту
        // if (progress >= 0.7 && !pos.isTrailingActive) {
        //   log(
        //     1,
        //     `💰 [${symbol}] Price moved 70% to TP. Locking in profit (Trailing)!`
        //   );

        //   // Гарантуємо собі 20% від загального руху (Lock Profit)
        //   const profitLock = distTotal * 0.2;

        //   if (pos.side === "long") pos.sl = pos.entryPrice + profitLock;
        //   else pos.sl = pos.entryPrice - profitLock;

        //   pos.isTrailingActive = true; // Ставимо прапорець, щоб не спамити
        //   // (isBreakevenActive теж залишається true, це ок)

        //   ledger.positions[symbol] = pos;
        //   enqueueLedgerOperation(
        //     async () => await saveLedger(),
        //     symbol,
        //     "UPDATE_SL"
        //   );
        // }
      }
    }

    // 📉 STANDARD EXIT LOGIC (SL / TP Check)
    if (!shouldExit && currentPrice) {
      if (pos.side === "long") {
        if (currentPrice <= pos.sl) {
          shouldExit = true;
          exitReason =
            pos.isBreakevenActive || pos.isTrailingActive
              ? "SL (Profit Protect)"
              : "SL";
        } else if (currentPrice >= pos.tp) {
          shouldExit = true;
          exitReason = "TP";
        }
      } else {
        // SHORT
        if (currentPrice >= pos.sl) {
          shouldExit = true;
          exitReason =
            pos.isBreakevenActive || pos.isTrailingActive
              ? "SL (Profit Protect)"
              : "SL";
        } else if (currentPrice <= pos.tp) {
          shouldExit = true;
          exitReason = "TP";
        }
      }
    }
  }

  // 🚀 EXECUTION
  if (shouldExit) {
    symbolBusyForExit[symbol] = now + 5000;
    let execPrice = ticker ? ticker.last : null;

    if (!execPrice) {
      exchange
        .fetchOrderBook(symbol, 20)
        .then((ob) => {
          const side = pos.side === "long" ? "sell" : "buy";
          execPrice = calculateVWAP(ob, side, pos.qty);
          if (!execPrice)
            execPrice = side === "sell" ? ob.bids[0][0] : ob.asks[0][0];
          closePosition(symbol, exitReason, execPrice);
        })
        .catch((e) => log(4, `Exit Error: ${e.message}`));
    } else {
      closePosition(symbol, exitReason, execPrice);
    }
  }
}

function getDynamicCooldown(symbol, atrRatio, ledger) {
  // 1. Базовий час (Твоя логіка)
  // Висока волатильність (atrRatio > 1.2) -> 45 хв (хочемо швидше повернутись)
  // Низька волатильність -> 75 хв (даємо "болоту" розсмоктатись)
  const baseMs = atrRatio > 1.2 ? 45 * 60 * 1000 : 75 * 60 * 1000;

  // 2. Експоненціальний множник (Захист від серії стопів)
  // Беремо поточну кількість лузів підряд (або 1, якщо це перший)
  const lossCount = ledger.meta.consecutiveLosses[symbol] || 1;

  // Обмежуємо множник максимум 3х (щоб не банити на добу)
  // 1-й стоп = 1x
  // 2-й стоп = 2x
  // 3-й стоп = 3x
  const multiplier = Math.min(lossCount, 3);

  const finalCooldown = baseMs * multiplier;

  // Логування для розуміння, що відбувається
  // log(2, `⏳ Cooldown calc for ${symbol}: Base ${baseMs/60000}m * x${multiplier} (Losses: ${lossCount}) = ${finalCooldown/60000}m`);

  return finalCooldown;
}

function closePosition(symbol, reason, execPrice) {
  pendingCloseRequests.add(symbol);

  const queued = enqueueLedgerOperation(
    async () => {
      const pos = ledger.positions[symbol];
      if (!pos) return;

      log(1, `[${symbol}] 🏁 ${reason} EXIT. VWAP: ${execPrice.toFixed(4)}`);

      const sideMult = pos.side === "long" ? 1 : -1;
      const grossPnl = (execPrice - pos.entryPrice) * pos.qty * sideMult;
      const feeRate = pos.feeRate || 0.0005;
      const totalFees =
        (pos.entryPrice * pos.qty + execPrice * pos.qty) * feeRate;
      const netPnl = grossPnl - totalFees;
      const returnAmount = pos.marginLocked + netPnl;

      ledger.meta.balance += returnAmount;
      if (ledger.meta.balance < 0) ledger.meta.balance = 0;

      // Вважаємо перемогою, якщо PnL > 0.
      // (Технічно Breakeven може бути -0.05 через комісії, тоді це піде в блок !isWin,
      //  але це нормально, нехай відпочине 45 хв, якщо навіть БУ не витягнув комісію)
      const isWin = netPnl > 0;

      if (isWin) {
        // WIN або чистоплюсовий Breakeven
        if (!ledger.meta.consecutiveLosses) ledger.meta.consecutiveLosses = {};

        ledger.meta.consecutiveLosses[symbol] = 0; // Скидаємо лічильник

        if (!ledger.meta.cooldowns) ledger.meta.cooldowns = {};
        ledger.meta.cooldowns[symbol] =
          Date.now() + TRADE_SETTINGS.COOLDOWN_AFTER_WINS;
      } else {
        // --- 🛡️ SAFETY FIX START ---
        // Переконуємось, що об'єкт існує
        if (!ledger.meta.consecutiveLosses) {
          ledger.meta.consecutiveLosses = {};
        }
        // Ініціалізуємо лічильник для монети, якщо немає
        if (!ledger.meta.consecutiveLosses[symbol]) {
          ledger.meta.consecutiveLosses[symbol] = 0;
        }
        // --- 🛡️ SAFETY FIX END ---

        ledger.meta.consecutiveLosses[symbol] += 1; // +1 до серії невдач

        // 2. Рахуємо ATR Ratio
        const ind = globalCache.indicators[symbol];
        let atrRatio = 1.0;
        if (ind && ind.atr10 && ind.atr10.length > 50) {
          const i = ind.atr10.length - 1;
          const atrNow = ind.atr10[i];
          const look = 50;
          const subset = ind.atr10.slice(i - look, i);
          // Захист від ділення на нуль або порожнього масиву
          if (subset.length > 0) {
            const atrSMA = subset.reduce((a, b) => a + b, 0) / subset.length;
            atrRatio = atrNow / (atrSMA || 1);
          }
        }

        // 3. Отримуємо час бану (Функція має бути оголошена в цьому ж файлі!)
        const cooldownMs = getDynamicCooldown(symbol, atrRatio, ledger);

        // 4. Записуємо час розблокування
        // Переконуємось, що cooldowns об'єкт існує
        if (!ledger.meta.cooldowns) ledger.meta.cooldowns = {};
        ledger.meta.cooldowns[symbol] = Date.now() + cooldownMs;

        log(
          1,
          `🛑 [${symbol}] SL Hit. Volatility: ${atrRatio.toFixed(
            2
          )}. Cooldown: ${(cooldownMs / 60000).toFixed(0)} min (Loss streak: ${
            ledger.meta.consecutiveLosses[symbol]
          })`
        );
      }

      ledger.history.push({
        symbol,
        side: pos.side,
        reason,
        entryPrice: pos.entryPrice,
        exitPrice: execPrice,
        qty: pos.qty,
        pnl: netPnl,
        duration: (Date.now() - pos.startTime) / 1000,
        timestamp: Date.now(),
      });

      if (ledger.history.length > MAX_HISTORY_LEN) ledger.history.shift();

      delete ledger.positions[symbol];
      await saveLedger();

      log(
        1,
        `[${symbol}] Closed. PnL: ${netPnl.toFixed(
          2
        )} USD. Bal: ${ledger.meta.balance.toFixed(2)}`
      );
    },
    symbol,
    "CLOSE"
  );

  if (!queued) {
    pendingCloseRequests.delete(symbol);
  }
}

async function runDataLoop() {
  while (!shouldStop) {
    const start = Date.now();

    try {
      const heldSymbols = Object.keys(ledger.positions);
      const allSymbols = [...new Set([...supportedSymbols, ...heldSymbols])];
      await updateDataCache(allSymbols);

      // 2. Periodic Scanner (Every hour)
      if (Date.now() % (60 * 60 * 1000) < 10000 && !isScanning) {
        const newSymbols = await fetchDynamicSymbols();
        if (newSymbols.length > 0) supportedSymbols = newSymbols;
      }
    } catch (e) {
      log(4, "Data Loop Error:", e);
    }

    // Determine sleep to maintain poll interval (e.g. 2s)
    const elapsed = Date.now() - start;
    const wait = Math.max(100, TIMING_SETTINGS.POLL_INTERVAL_MS - elapsed);
    await sleep(wait);
  }
}

async function updateDataCache(symbols) {
  const { API_CONCURRENCY_LIMIT } = TIMING_SETTINGS;

  // Fetch Tickers
  const tPool = new Set();
  const newTickers = {};
  for (const s of symbols) {
    while (tPool.size >= API_CONCURRENCY_LIMIT) await Promise.race(tPool);
    const p = exchange
      .fetchTicker(s)
      .then((t) => (newTickers[s] = t))
      .catch(() => {});
    const wrapper = p.finally(() => tPool.delete(wrapper));
    tPool.add(wrapper);
  }
  await Promise.all(tPool);

  // Fetch Candles
  const newInds = {};
  const cPool = new Set();

  for (const s of symbols) {
    while (cPool.size >= API_CONCURRENCY_LIMIT) await Promise.race(cPool);

    const p = (async () => {
      try {
        const ohlcv = await exchange.fetchOHLCV(
          s,
          STRATEGY_CONSTANTS.TF_ENTRY,
          undefined,
          STRATEGY_CONSTANTS.WARMUP_CANDLE_COUNT + 50
        );
        if (!ohlcv || ohlcv.length < STRATEGY_CONSTANTS.WARMUP_CANDLE_COUNT)
          return;

        const candleDurationMs =
          Number(STRATEGY_CONSTANTS.TF_ENTRY.replace("m", "")) * 60 * 1000;
        const currentCandleOpenTime =
          Math.floor(Date.now() / candleDurationMs) * candleDurationMs;

        // const currentCandleOpenTime = Math.floor(Date.now() / 300000) * 300000;
        if (ohlcv[ohlcv.length - 1][0] >= currentCandleOpenTime) {
          ohlcv.pop();
        }

        const o = [];
        const h = [];
        const l = [];
        const c = [];
        const v = [];
        const typical = []; // ✅ Додаємо масив для Typical Price

        for (const candle of ohlcv) {
          const high = candle[2];
          const low = candle[3];
          const close = candle[4];

          o.push(candle[1]);
          h.push(high);
          l.push(low);
          c.push(close);
          v.push(candle[5]);

          // ✅ Розрахунок Typical Price (HLC/3)
          typical.push((high + low + close) / 3);
        }

        const bb = computeBollingerBands(typical, 20, 2);

        const obvRaw = computeOBV(c, v); // RAW OBV (не згладжений)

        // EMA(ΔOBV) — згладжений моментум
        const obvMomentum = computeOBV_Momentum(obvRaw, 5);

        newInds[s] = {
          opens: o,
          closes: c,
          high: h,
          low: l,
          atr10: computeATR(h, l, c, STRATEGY_CONSTANTS.ATR_PERIOD),
          rsi: computeRSI(c, STRATEGY_CONSTANTS.RSI_PERIOD),
          adx: computeADX(h, l, c, STRATEGY_CONSTANTS.ATR_PERIOD),
          bbUpper: bb.upper,
          bbLower: bb.lower,
          obvRaw: obvRaw, // ➤ використовується для порівняння pivot vs confirm
          obvMomentum: obvMomentum, // ➤ згладжений тренд сили для додаткового фільтру
        };
      } catch (e) {
        log(4, `[${s}] Candle Fetch Error: ${e.message}`);
      }
    })();
    const wrapper = p.finally(() => cPool.delete(wrapper));
    cPool.add(wrapper);
  }
  await Promise.all(cPool);

  // Atomic update
  globalCache = {
    ...globalCache,
    tickers: { ...globalCache.tickers, ...newTickers },
    indicators: { ...globalCache.indicators, ...newInds },
    serverTime: Date.now(),
  };
}

// ====================================================================
// 🚀 MAIN ENTRY
// ====================================================================

async function main() {
  log(1, `--- 🚀 V64 FORTRESS (Decoupled Loops) STARTED ---`);
  initializeExchange();
  try {
    await withRetry(() => exchange.loadMarkets());
  } catch (e) {
    log(4, "Fatal: Failed to load markets", e);
    process.exit(1);
  }

  await loadLedger();
  startLedgerWorker();

  // Init symbols
  supportedSymbols = await fetchDynamicSymbols();

  // START LOOPS
  // 1. Slow Loop (Data)
  runDataLoop();

  // 2. Fast Loop (Strategy) - Runs frequently (e.g. every 200ms)
  log(1, "✅ Engines running...");
  while (!shouldStop) {
    const start = Date.now();
    try {
      const heldSymbols = Object.keys(ledger.positions);
      heldSymbols.forEach((s) => monitorSymbol(s));
      supportedSymbols.forEach((s) => processSymbol(s));
    } catch (e) {
      log(4, "Fast Loop Error:", e);
    }

    const elapsed = Date.now() - start;
    const wait = Math.max(50, 200 - elapsed); // Aim for 200ms ticks
    await sleep(wait);
  }
}

process.on("SIGINT", () => {
  shouldStop = true;
  setTimeout(() => process.exit(0), 2000);
});
main().catch((e) => {
  log(4, "Fatal:", e);
  process.exit(1);
});
