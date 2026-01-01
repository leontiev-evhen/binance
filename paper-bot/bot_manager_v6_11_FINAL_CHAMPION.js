// bot_manager_v7_2_0_prod.js
// V7.2.0: ВИРОБНИЧА СТІЙКІСТЬ (Production Grade Infrastructure)
//
// 1. 🏆 СТРАТЕГІЯ: V8-Fixed (30m/5m, Fixed SL 2.0, TP 2.5, NoEMA, MAX_CONFIRM=5)
// 2. 🏛️ АРХІТЕКТУРА: V7.1.8 (Atomic & Integrity)
//
// 3. ❗️ ФІНАЛЬНІ МЕХАНІЗМИ ЗАХИСТУ:
//    - ✅ Атомарне оновлення глобального балансу (Critical Queue).
//    - ✅ Повна стійкість I/O: резервне копіювання стану (.bak) та таймаути запису.
//    - ✅ Обробка API-лімітів: логіка Retry (3 спроби) для всіх fetch-запитів.
//    - ✅ Захист від "завислих" позицій (Force Close після 8 годин) та Race Conditions.
//    - ✅ Коректна логіка ATR (SMMA) та захист від NaN.

import ccxt from "ccxt";
import WebSocket from "ws";
import { createObjectCsvWriter } from "csv-writer";
import fs from "fs/promises";
import * as fsSync from "fs";
import { getActivePairs } from "./scanner.js";
import PQueue from "p-queue";

// ========== CONFIG (Фінал V8 + V6.11) ==========
const LOG_LEVEL = "info";

// V7.0: Налаштування Менеджера
const GLOBAL_BALANCE = 200;
const MAX_CONCURRENT_TRADES = 3;
const REFRESH_INTERVAL_MS = 1000 * 60 * 60 * 4;
const FALLBACK_POLL_INTERVAL_MS = 15 * 1000;

// V7.0: Налаштування Черги API
const API_QUEUE_INTERVAL_MS = 1000;
const API_QUEUE_CAP = 30;
const MANAGER_CRITICAL_TIMEOUT_MS = 3000;
const MAX_RETRY_ATTEMPTS = 3;

// V7.0: Налаштування Стратегії (Чемпіон V8-NoEMA)
const TF_TREND = "30m";
const TF_ENTRY = "5m";
const TF_TREND_MS = 30 * 60 * 1000;
const TF_ENTRY_MS = 5 * 60 * 1000;

const RISK_PER_TRADE = 0.02;
const CANDLES_TO_FETCH = 250;
const MAX_CANDLE_LIMIT = 5000;
const POSITION_TIMEOUT_MS = 8 * 60 * 60 * 1000;

// V8 (Оригінал): Фіксовані SL/TP
const ATR_PERIOD = 14;
const ATR_SL_MULT = 2.0;
const ATR_TP_MULT = 2.5;

const STROCH_K = 14;
const STROCH_SMOOTH = 3;
const STROCH_D = 3;
const STOCH_OVERBOUGHT = 80;
const STOCH_OVERSOLD = 20;

const MAX_CONFIRMATION_MS = 5 * 5 * 60 * 1000;
const TREND_DURATION_MS = 30 * 60 * 1000;
const COOLDOWN_MS = 1000 * 60 * 10;

const WS_FUTURES_URL = "wss://fstream.binance.com/ws";
const CSV_DIR = "trades_v7_logs";
const STATE_DIR = "state_v7_logs";

// ========== ГЛОБАЛЬНІ СЕРВІСИ ==========
const binance = new ccxt.binance({
  enableRateLimit: true,
  options: { defaultType: "future" },
});

const binanceQueue = new PQueue({
  interval: API_QUEUE_INTERVAL_MS,
  intervalCap: API_QUEUE_CAP,
});

const criticalManagerQueue = new PQueue({ concurrency: 1 });

// ========== HELPERS (Логування, Математика) ==========
const LOG_LEVELS = { debug: 1, info: 2, warn: 3, error: 4 };
const CURRENT_LOG_LEVEL = LOG_LEVELS[LOG_LEVEL] || 2;

const logDebug = (prefix, ...args) => {
  if (CURRENT_LOG_LEVEL <= LOG_LEVELS.debug)
    console.log(`[DEBUG] ${prefix}`, ...args);
};
const logInfo = (prefix, ...args) => {
  if (CURRENT_LOG_LEVEL <= LOG_LEVELS.info) console.log(`${prefix}`, ...args);
};
const logWarn = (prefix, ...args) => {
  if (CURRENT_LOG_LEVEL <= LOG_LEVELS.warn)
    console.warn(`[WARN] ⚠️ ${prefix}`, ...args);
};
const logError = (prefix, ...args) => {
  if (CURRENT_LOG_LEVEL <= LOG_LEVELS.error)
    console.error(`[ERROR] ❌ ${prefix}`, ...args);
};

const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

function floorToStep(qty, step) {
  if (!isFinite(step) || step <= 0) return qty;
  return Math.floor(qty / step) * step;
}

const getLocalTimestamp = (dateInput = new Date()) => {
  const date = typeof dateInput === "number" ? new Date(dateInput) : dateInput;
  const options = {
    timeZone: "UTC",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  };
  return date.toLocaleString("sv-SE", options) + " Z";
};

// ❗️ Пункт 7: Логіка Retry для API
async function withRetry(fn, attempts = MAX_RETRY_ATTEMPTS, context = "") {
  for (let i = 0; i < attempts; i++) {
    try {
      return await fn();
    } catch (e) {
      if (
        i < attempts - 1 &&
        (e.message.includes("429") ||
          e.message.includes("timeout") ||
          e.message.includes("ECONN"))
      ) {
        const delay = 1000 * (i + 1);
        console.warn(
          `[RETRY] ⚠️ ${context} Помилка: ${e.message}. Повтор через ${
            delay / 1000
          }с...`
        );
        await sleep(delay);
        continue;
      }
      throw e;
    }
  }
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
function computeStoch(highs, lows, closes) {
  const rawK = computeRawK(highs, lows, closes, STROCH_K);
  const K = smmaArray(rawK, STROCH_SMOOTH);
  const D = smmaArray(K, STROCH_D);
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
        res[i] = values[i];
      }
    }
  }
  return res;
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

  return smmaArray(tr, period);
}

// ========== КЛАС БОТА (V7.2.0 Prod) ==========
class StrategyBot {
  symbol_ccxt;
  symbol_ws;
  prefix;

  // Ізольований стан
  virtualBalance;
  stats = { wins: 0, losses: 0, totalPnL: 0 };
  manager;

  // Стан стратегії
  marketLimits = {};
  t_trend_data = { times: [], highs: [], lows: [], closes: [], atrFast: [] };
  t_entry_data = { times: [], highs: [], lows: [], closes: [] };

  pendingSignal = null;
  currentPosition = { status: "closed" };
  lastTradeClosedAt = 0;
  isStopping = false;
  isResyncing = false;
  isClosing = false;

  // Об'єкти
  ws_trend = null;
  ws_entry = null;
  ws_ticks = null;
  csvWriter;
  csvWriteQueue = Promise.resolve();
  stateWriteQueue = Promise.resolve();

  jsonParseErrors = { trend: 0, entry: 0, ticks: 0 };
  wsReconnectTimers = new Map();

  constructor(symbol_ccxt, symbol_ws, initialBalance, manager) {
    this.symbol_ccxt = symbol_ccxt;
    this.symbol_ws = symbol_ws;
    this.prefix = `[${symbol_ccxt}]`;
    this.manager = manager;

    if (!fs.mkdir) {
      logWarn(
        this.prefix,
        "fs.promises не підтримує mkdir, використовуємо синхронний."
      );
      try {
        fsSync.mkdirSync(CSV_DIR, { recursive: true });
      } catch (e) {
        logError(this.prefix, "Помилка створення CSV_DIR: " + e.message);
      }
      try {
        fsSync.mkdirSync(STATE_DIR, { recursive: true });
      } catch (e) {
        logError(this.prefix, "Помилка створення STATE_DIR: " + e.message);
      }
    } else {
      fs.mkdir(CSV_DIR, { recursive: true }).catch((e) =>
        logError(this.prefix, "Помилка створення CSV_DIR: " + e.message)
      );
      fs.mkdir(STATE_DIR, { recursive: true }).catch((e) =>
        logError(this.prefix, "Помилка створення STATE_DIR: " + e.message)
      );
    }

    // Завантажуємо стан перед встановленням балансу
    this.loadState(initialBalance);

    const csvPath = `${CSV_DIR}/trades_v7_${symbol_ccxt.replace("/", "_")}.csv`;

    this.csvWriter = createObjectCsvWriter({
      path: csvPath,
      header: [
        { id: "symbol", title: "SYMBOL" },
        { id: "side", title: "SIDE" },
        { id: "entryTime", title: "ENTRY_TIME" },
        { id: "entryPrice", title: "ENTRY_PRICE" },
        { id: "exitTime", title: "EXIT_TIME" },
        { id: "exitPrice", title: "EXIT_PRICE" },
        { id: "qty", title: "QTY" },
        { id: "pnlUsd", title: "PNL_USD" },
        { id: "reason", title: "EXIT_REASON" },
        { id: "balance", title: "BALANCE_AFTER" },
      ],
      append: fsSync.existsSync(csvPath),
    });

    logInfo(
      this.prefix,
      `💡 Екземпляр бота СТВОРЕНО (Баланс: ${this.virtualBalance.toFixed(
        2
      )} USD, PnL: ${this.stats.totalPnL.toFixed(2)} USD)`
    );
  }

  // --- Управління Станом (state) ---
  get stateFilePath() {
    return `${STATE_DIR}/state_${this.symbol_ccxt.replace("/", "_")}.json`;
  }
  get stateBakFilePath() {
    return `${STATE_DIR}/state_${this.symbol_ccxt.replace("/", "_")}.json.bak`;
  }

  async loadState(initialBalance) {
    let filePath = this.stateFilePath;

    if (
      fsSync.existsSync(this.stateBakFilePath) &&
      !fsSync.existsSync(this.stateFilePath)
    ) {
      filePath = this.stateBakFilePath;
      logWarn(
        this.prefix,
        "Основний файл стану відсутній. Використовую резервну копію."
      );
    }

    try {
      if (fsSync.existsSync(filePath)) {
        const data = fsSync.readFileSync(filePath, "utf8");
        let state;
        try {
          state = JSON.parse(data);
        } catch (e) {
          logError(
            this.prefix,
            `❌ Помилка парсингу стану: ${e.message}. Скидаю стан.`
          );
          this.virtualBalance = initialBalance;
          return;
        }

        this.stats = state.stats;
        this.virtualBalance = state.virtualBalance;
        this.lastTradeClosedAt = state.lastTradeClosedAt || 0;

        if (state.currentPosition && state.currentPosition.status === "open") {
          this.currentPosition = state.currentPosition;
          const entryTimeMs = new Date(
            this.currentPosition.entryTime
          ).getTime();

          if (Date.now() - entryTimeMs > POSITION_TIMEOUT_MS) {
            logError(
              this.prefix,
              `❌ Позиція старше ${
                POSITION_TIMEOUT_MS / (1000 * 60 * 60)
              } годин. Буде закрита примусово.`
            );
            this.currentPosition.forceClose = true;
          } else {
            logWarn(
              this.prefix,
              `⚠️ ВІДНОВЛЕНО відкриту позицію: ${this.currentPosition.side.toUpperCase()} @ ${this.currentPosition.entryPrice.toFixed(
                4
              )}`
            );
          }
        } else {
          this.currentPosition = { status: "closed" };
        }

        this.manager.updateGlobalBalance(this.stats.totalPnL);
      } else {
        this.virtualBalance = initialBalance;
      }
    } catch (e) {
      logError(
        this.prefix,
        `Помилка читання стану: ${e.message}. Починаю з початкового балансу.`
      );
      this.virtualBalance = initialBalance;
    }
  }

  async saveState() {
    const state = {
      virtualBalance: this.virtualBalance,
      stats: this.stats,
      currentPosition: this.currentPosition,
      lastTradeClosedAt: this.lastTradeClosedAt,
    };

    const stateData = JSON.stringify(state, null, 2);

    this.stateWriteQueue = this.stateWriteQueue
      .then(async () => {
        if (fsSync.existsSync(this.stateFilePath)) {
          await fs
            .rename(this.stateFilePath, this.stateBakFilePath)
            .catch((e) =>
              logError(this.prefix, `Помилка створення .bak: ${e.message}`)
            );
        }

        const writePromise = fs.writeFile(
          this.stateFilePath,
          stateData,
          "utf8"
        );
        const timeoutPromise = new Promise((_, reject) =>
          setTimeout(
            () => reject(new Error("Таймаут 3с запису стану")),
            MANAGER_CRITICAL_TIMEOUT_MS
          )
        );

        return Promise.race([writePromise, timeoutPromise]);
      })
      .catch((e) => {
        logError(this.prefix, `❌ КРИТИЧНА ПОМИЛКА запису стану: ${e.message}`);
        if (fsSync.existsSync(this.stateBakFilePath)) {
          fs.rename(this.stateBakFilePath, this.stateFilePath).catch((e) =>
            logError(this.prefix, `Помилка відновлення з .bak: ${e.message}`)
          );
          logWarn(this.prefix, "Спроба відновлення стану з резервної копії...");
        }
      });

    await sleep(50);
  }

  // --- Методи життєвого циклу ---
  async start() {
    await this.warmUp();

    if (
      this.currentPosition.forceClose &&
      this.currentPosition.status === "open"
    ) {
      logWarn(this.prefix, "🔥 Негайне закриття позиції, старшої 8 годин...");
      await this.closePosition(
        this.currentPosition.entryPrice,
        "FORCE_CLOSE (Startup)"
      );
    }

    if (!this.isStopping) {
      this.connectKlineStream(
        TF_TREND,
        this.onTrendCandle.bind(this),
        TF_TREND_MS,
        "trend"
      );
      this.connectKlineStream(
        TF_ENTRY,
        this.onEntryCandle.bind(this),
        TF_ENTRY_MS,
        "entry"
      );

      if (this.currentPosition.status === "open") {
        this.startTickWatcher();
      }
    }
  }

  stop() {
    if (this.isStopping) {
      logDebug(this.prefix, "stop() проігноровано — вже зупиняється.");
      return;
    }
    this.isStopping = true;
    logInfo(this.prefix, `💤 Отримано сигнал зупинки. Заборона нових угод.`);
    if (this.currentPosition.status === "closed") {
      this.shutdown();
    }
  }

  async shutdown() {
    logInfo(this.prefix, `🔌 Повне вимкнення...`);

    logDebug(this.prefix, "Викликаємо saveState() перед вимкненням.");
    await this.saveState();
    await this.stateWriteQueue;

    [this.ws_trend, this.ws_entry, this.ws_ticks].forEach((ws) => {
      if (ws && ws.readyState !== WebSocket.CLOSED) ws.terminate();
    });
    this.ws_trend = null;
    this.ws_entry = null;
    this.ws_ticks = null;

    this.wsReconnectTimers.forEach(clearTimeout);
    this.wsReconnectTimers.clear();

    logDebug(this.prefix, `Очікуємо завершення запису CSV...`);
    const csvTimeout = new Promise((_, reject) =>
      setTimeout(() => reject(new Error("Таймаут 5с для CSV-запису")), 5000)
    );
    await Promise.race([this.csvWriteQueue, csvTimeout]).catch((err) => {
      logError(
        this.prefix,
        `Помилка при фінальному записі CSV: ${err.message}`
      );
    });

    this.manager.removeBot(this.symbol_ccxt);
  }

  async resync() {
    if (this.isResyncing || this.isStopping) return;
    if (this.isClosing) {
      logDebug(this.prefix, "resync() скасовано: триває closePosition.");
      return;
    }

    this.isResyncing = true;
    logWarn(
      this.prefix,
      "❗️ Виявлено ГЕП / Помилки JSON. Починаю повну ресинхронізацію..."
    );

    this.wsReconnectTimers.forEach(clearTimeout);
    this.wsReconnectTimers.clear();

    try {
      [this.ws_trend, this.ws_entry, this.ws_ticks].forEach((ws) => {
        if (ws && ws.readyState !== WebSocket.CLOSED) ws.terminate();
      });
      this.ws_trend = null;
      this.ws_entry = null;
      this.ws_ticks = null;

      await this.warmUp();

      if (
        this.currentPosition.forceClose &&
        this.currentPosition.status === "open"
      ) {
        logWarn(this.prefix, "🔥 Негайне закриття позиції, старшої 8 годин...");
        await this.closePosition(
          this.currentPosition.entryPrice,
          "FORCE_CLOSE (Resync)"
        );
      }

      if (!this.isStopping) {
        logInfo(this.prefix, "✅ Ресинхронізацію завершено. Перезапуск WSS...");
        this.connectKlineStream(
          TF_TREND,
          this.onTrendCandle.bind(this),
          TF_TREND_MS,
          "trend"
        );
        this.connectKlineStream(
          TF_ENTRY,
          this.onEntryCandle.bind(this),
          TF_ENTRY_MS,
          "entry"
        );

        if (this.currentPosition.status === "open") {
          this.startTickWatcher();
        }
      }

      this.jsonParseErrors = { trend: 0, entry: 0, ticks: 0 };
    } catch (e) {
      logError(this.prefix, `❌ КРИТИЧНИЙ ЗБІЙ у \`resync()\`: ${e.message}`);
      if (!this.isStopping) {
        await this.shutdown();
      }
    } finally {
      this.isResyncing = false;
    }
  }

  // ❗️ Пункт 7: Логіка Retry для API
  async fetchOHLCV_queued(tf, limit) {
    return binanceQueue.add(() =>
      withRetry(
        () => binance.fetchOHLCV(this.symbol_ccxt, tf, undefined, limit),
        MAX_RETRY_ATTEMPTS,
        `fetchOHLCV ${this.symbol_ccxt}/${tf}`
      )
    );
  }
  async fetchTicker_queued() {
    return binanceQueue.add(() =>
      withRetry(
        () => binance.fetchTicker(this.symbol_ccxt),
        MAX_RETRY_ATTEMPTS,
        `fetchTicker ${this.symbol_ccxt}`
      )
    );
  }

  async fetchMarketWithRetry(symbol) {
    await withRetry(
      () => binance.loadMarkets(),
      MAX_RETRY_ATTEMPTS,
      "loadMarkets"
    );
    return binance.markets[symbol];
  }

  async warmUp() {
    logDebug(this.prefix, `Прогріваємо індикатори...`);
    try {
      const market = await this.fetchMarketWithRetry(this.symbol_ccxt);

      if (!market || !market.limits) {
        throw new Error(
          `Ринок ${this.symbol_ccxt} не знайдено або відсутні 'limits'.`
        );
      }

      this.marketLimits = {
        stepSize: market.limits?.amount?.step ?? 0.00000001,
        minQty: market.limits?.amount?.min ?? 0.00000001,
        minNotional: market.limits?.cost?.min ?? 0.0,
      };

      const ohlcvTrend = await this.fetchOHLCV_queued(
        TF_TREND,
        CANDLES_TO_FETCH
      );
      this.t_trend_data = {
        times: [],
        highs: [],
        lows: [],
        closes: [],
        atrFast: [],
      };
      ohlcvTrend
        .map((c) => c.slice(0, 5))
        .filter((c) => c.every((v) => isFinite(v)))
        .forEach((c) =>
          this.updateCandleData(this.t_trend_data, c, TF_TREND_MS, true)
        );
      this.t_trend_data.atrFast = computeATR(
        this.t_trend_data.highs,
        this.t_trend_data.lows,
        this.t_trend_data.closes,
        ATR_PERIOD
      );

      const ohlcvEntry = await this.fetchOHLCV_queued(
        TF_ENTRY,
        CANDLES_TO_FETCH
      );
      this.t_entry_data = { times: [], highs: [], lows: [], closes: [] };
      ohlcvEntry
        .map((c) => c.slice(0, 5))
        .filter((c) => c.every((v) => isFinite(v)))
        .forEach((c) =>
          this.updateCandleData(this.t_entry_data, c, TF_ENTRY_MS, true)
        );

      logDebug(this.prefix, `Прогрів завершено.`);
    } catch (e) {
      logError(this.prefix, `Помилка прогріву: ${e.message}`);
      if (this.isStopping) {
        logDebug(
          this.prefix,
          `warmUp() catch: Пропуск shutdown (вже зупиняється).`
        );
        return;
      }
      this.isStopping = true;
      await this.shutdown();
    }
  }

  connectKlineStream(tf, messageHandler, tf_ms, errorKey) {
    if (this.isStopping) return;
    const wsKey = tf === TF_TREND ? "ws_trend" : "ws_entry";

    if (this.wsReconnectTimers.has(wsKey)) {
      logDebug(
        this.prefix,
        `[WSS @${tf}]: Проігноровано, таймер реконекту вже активний.`
      );
      return;
    }

    const url = `${WS_FUTURES_URL}/${this.symbol_ws}@kline_${tf}`;
    const ws = new WebSocket(url);

    this[wsKey] = ws;

    ws.on("open", () => {
      logDebug(this.prefix, `[WSS @${tf}]: Підключено.`);
      if (this.wsReconnectTimers.has(wsKey)) {
        clearTimeout(this.wsReconnectTimers.get(wsKey));
        this.wsReconnectTimers.delete(wsKey);
      }
    });
    ws.on("message", (raw) => {
      try {
        const msg = JSON.parse(raw);
        if (msg.k && msg.k.x === true) {
          this.jsonParseErrors[errorKey] = 0;
          const klineData = [
            msg.k.t,
            parseFloat(msg.k.o),
            parseFloat(msg.k.h),
            parseFloat(msg.k.l),
            parseFloat(msg.k.c),
          ];
          if (!klineData.slice(1).every((v) => isFinite(v))) {
            logDebug(this.prefix, `[WSS @${tf}]: Проігноровано NaN свічку.`);
            return;
          }
          messageHandler(klineData, tf_ms);
        }
      } catch (e) {
        logError(this.prefix, `[WSS @${tf}]: Помилка парсингу: ${e.message}`);
        this.jsonParseErrors[errorKey]++;
        if (this.jsonParseErrors[errorKey] > 3) {
          logError(
            this.prefix,
            `[WSS @${tf}]: Отримано > 3 помилок парсингу поспіль!`
          );
          this.resync();
        }
      }
    });

    let errorCount = 0;
    ws.on("error", (err) => {
      logError(this.prefix, `[WSS @${tf}]: Помилка: ${err.message}`);
      errorCount++;
      if (errorCount > 3) {
        logError(
          this.prefix,
          `[WSS @${tf}]: Отримано > 3 помилок WSS. Починаю resync.`
        );
        this.resync();
      }
    });

    ws.on("close", (code) => {
      if (this.isStopping || this.isResyncing) {
        logInfo(
          this.prefix,
          `[WSS @${tf}]: З'єднання закрито (планова зупинка/resync).`
        );
        return;
      }

      logWarn(
        this.prefix,
        `[WSS @${tf}]: З'єднання закрито (код ${code}). Перепідключення через 5с...`
      );

      if (this[wsKey] && this[wsKey].readyState !== WebSocket.CLOSED) {
        this[wsKey].terminate();
      }
      this[wsKey] = null;

      if (!this.wsReconnectTimers.has(wsKey)) {
        const timerId = setTimeout(() => {
          if (this.isStopping || this.isResyncing) {
            this.wsReconnectTimers.delete(wsKey);
            return;
          }
          this.wsReconnectTimers.delete(wsKey);
          this.connectKlineStream(tf, messageHandler, tf_ms, errorKey);
        }, 5000);
        this.wsReconnectTimers.set(wsKey, timerId);
      }
    });
  }

  updateCandleData(dataStore, kline, tf_ms, isWarmingUp = false) {
    const lastTime = dataStore.times.at(-1);

    if (lastTime && kline[0] <= lastTime) {
      return;
    }

    if (!isWarmingUp && lastTime && kline[0] - lastTime > tf_ms * 1.5) {
      this.resync();
      return;
    }

    const klinePrice = kline[4];
    dataStore.times.push(kline[0]);
    dataStore.highs.push(kline[2]);
    dataStore.lows.push(kline[3]);
    dataStore.closes.push(klinePrice);

    if (dataStore === this.t_trend_data && !isWarmingUp) {
      const lastTR = Math.max(
        kline[2] - kline[3],
        Math.abs(kline[2] - (dataStore.closes.at(-2) ?? klinePrice)),
        Math.abs(kline[3] - (dataStore.closes.at(-2) ?? klinePrice))
      );

      const lastAtrFast = dataStore.atrFast.at(-1);

      if (isFinite(lastAtrFast) && lastAtrFast > Number.EPSILON) {
        const newAtr = (lastAtrFast * (ATR_PERIOD - 1) + lastTR) / ATR_PERIOD;
        dataStore.atrFast.push(newAtr);
      } else {
        logWarn(
          this.prefix,
          `⚠️ ATR став невалідним (${lastAtrFast}). Повний перерахунок.`
        );
        dataStore.atrFast = computeATR(
          dataStore.highs,
          dataStore.lows,
          dataStore.closes,
          ATR_PERIOD
        );
      }
    }

    while (dataStore.times.length > MAX_CANDLE_LIMIT) {
      dataStore.times.shift();
      dataStore.highs.shift();
      dataStore.lows.shift();
      dataStore.closes.shift();
      if (dataStore === this.t_trend_data) {
        dataStore.atrFast.shift();
      }
    }
  }

  // --- Логіка Торгівлі ---
  onTrendCandle(kline, tf_ms) {
    if (this.isResyncing) return;

    logDebug(
      this.prefix,
      `--- Оновлення ${TF_TREND}: ${getLocalTimestamp(kline[0])} ---`
    );
    this.updateCandleData(this.t_trend_data, kline, tf_ms);

    if (this.isStopping) return;
    if (this.currentPosition.status === "open") return;
    if (this.pendingSignal) return;
    if (Date.now() - this.lastTradeClosedAt < COOLDOWN_MS) return;

    if (!this.manager.canOpenNewTrade()) {
      logDebug(
        this.prefix,
        `⚪️ Пропуск (досягнуто глобального ліміту ${MAX_CONCURRENT_TRADES})`
      );
      return;
    }

    if (
      this.t_trend_data.times.length < STROCH_K + STROCH_SMOOTH + STROCH_D ||
      this.t_trend_data.times.length < ATR_PERIOD
    ) {
      logDebug(this.prefix, `⚪️ Пропуск (Індикатори ще "гріються")`);
      return;
    }

    const stochTrend = computeStoch(
      this.t_trend_data.highs,
      this.t_trend_data.lows,
      this.t_trend_data.closes
    );
    const crossTrend = detectCrossover(stochTrend.K, stochTrend.D);
    const kTrend = stochTrend.K.at(-1);
    const dTrend = stochTrend.D.at(-1);
    const atrVal = this.t_trend_data.atrFast.at(-1);

    if (!isFinite(atrVal) || atrVal <= Number.EPSILON) {
      logDebug(this.prefix, `⚪️ Пропуск: Невалідний ATR (${atrVal})`);
      return;
    }

    if (!crossTrend) return;

    let signalSide = null;
    if (
      crossTrend === "bull" &&
      kTrend < STOCH_OVERSOLD &&
      dTrend < STOCH_OVERSOLD
    ) {
      signalSide = "long";
    } else if (
      crossTrend === "bear" &&
      kTrend > STOCH_OVERBOUGHT &&
      dTrend > STOCH_OVERBOUGHT
    ) {
      signalSide = "short";
    }

    if (signalSide) {
      this.pendingSignal = {
        side: signalSide,
        atr: atrVal,
        signalTime: kline[0],
      };
      logInfo(
        this.prefix,
        `\n🔔 ${TF_TREND} СИГНАL: ${signalSide.toUpperCase()}! Очікуємо ${TF_ENTRY}...`
      );
    }
  }

  onEntryCandle(kline, tf_ms) {
    if (this.isResyncing) return;

    this.updateCandleData(this.t_entry_data, kline, tf_ms);
    const currentTime = kline[0];

    if (this.currentPosition.status === "open") return;
    if (!this.pendingSignal) return;
    if (this.isStopping) {
      this.pendingSignal = null;
      return;
    }
    if (Date.now() - this.lastTradeClosedAt < COOLDOWN_MS) return;

    const confirmationDeadline =
      this.pendingSignal.signalTime + TREND_DURATION_MS + MAX_CONFIRMATION_MS;

    if (currentTime >= confirmationDeadline) {
      logDebug(
        this.prefix,
        `⌛ Сигнал ${TF_TREND} (${
          this.pendingSignal.side
        }) signalTime: ${getLocalTimestamp(
          this.pendingSignal.signalTime
        )}, currentTime: ${getLocalTimestamp(currentTime)} протух.`
      );
      this.pendingSignal = null;
      return;
    }

    if (this.t_entry_data.times.length < STROCH_K + STROCH_SMOOTH + STROCH_D) {
      return;
    }

    const stoch5 = computeStoch(
      this.t_entry_data.highs,
      this.t_entry_data.lows,
      this.t_entry_data.closes
    );
    const cross5 = detectCrossover(stoch5.K, stoch5.D);

    const confirmationFound =
      (this.pendingSignal.side === "long" && cross5 === "bull") ||
      (this.pendingSignal.side === "short" && cross5 === "bear");

    if (confirmationFound) {
      logInfo(
        this.prefix,
        `   ✅ ${TF_ENTRY} Підтвердження ЗНАЙДЕНО! (${cross5})`
      );
      const entryPrice = kline[4];
      this.openPaperTrade(
        this.pendingSignal.side,
        entryPrice,
        this.pendingSignal
      );
      this.pendingSignal = null;
    }
  }

  // --- Управління Угодою ---
  openPaperTrade(side, entryPrice, signalData) {
    if (this.currentPosition.status === "open") return;
    if (this.isStopping) {
      logWarn(this.prefix, `Вхід скасовано (бот зупиняється).`);
      return;
    }

    if (!this.manager.registerNewTrade(this.symbol_ccxt)) {
      logWarn(
        this.prefix,
        `Вхід скасовано (Менеджер відхилив, ліміт ${MAX_CONCURRENT_TRADES}).`
      );
      return;
    }

    const atrVal = signalData.atr;

    const stopPrice =
      side === "long"
        ? entryPrice - ATR_SL_MULT * atrVal
        : entryPrice + ATR_SL_MULT * atrVal;

    const tpPrice =
      side === "long"
        ? entryPrice + ATR_TP_MULT * atrVal
        : entryPrice - ATR_TP_MULT * atrVal;

    const perUnitRisk = Math.abs(entryPrice - stopPrice);

    if (!isFinite(perUnitRisk) || perUnitRisk <= Number.EPSILON) {
      logWarn(
        this.prefix,
        `Вхід скасовано (нульовий ризик, perUnitRisk = ${perUnitRisk})`
      );
      this.manager.deregisterTrade(this.symbol_ccxt);
      return;
    }

    const usdRisk = this.virtualBalance * RISK_PER_TRADE;
    const rawQty = usdRisk / perUnitRisk;

    const qty = floorToStep(rawQty, this.marketLimits.stepSize);
    const notionalValue = qty * entryPrice;

    if (
      qty < this.marketLimits.minQty ||
      notionalValue < this.marketLimits.minNotional
    ) {
      logWarn(this.prefix, `Вхід скасовано (недостатній розмір)`);
      logWarn(
        this.prefix,
        `     Qty: ${qty} (min: ${
          this.marketLimits.minQty
        }), Notional: ${notionalValue.toFixed(4)} (min: ${
          this.marketLimits.minNotional
        })`
      );
      this.manager.deregisterTrade(this.symbol_ccxt);
      return;
    }

    this.currentPosition = {
      qty,
      side,
      entryPrice,
      slPrice: stopPrice,
      tpPrice: tpPrice,
      status: "open",
      entryTime: getLocalTimestamp(),
    };

    this.saveState();

    logInfo(
      this.prefix,
      `\n🚀🚀🚀 ВХІД: ${side.toUpperCase()} @ ${entryPrice.toFixed(4)}`
    );
    logInfo(
      this.prefix,
      `     SL: ${stopPrice.toFixed(4)} | TP: ${tpPrice.toFixed(
        4
      )} | Qty: ${qty} | Risk: ${usdRisk.toFixed(2)} USD`
    );
    this.startTickWatcher();
  }

  async closePosition(exitPrice, reason) {
    if (this.currentPosition.status !== "open" || this.isClosing) {
      logDebug(
        this.prefix,
        `❗️ closePosition() скасовано (status: ${this.currentPosition.status}, closing: ${this.isClosing})`
      );
      return;
    }
    if (this.isResyncing) {
      logDebug(this.prefix, "closePosition() скасовано: триває resync.");
      return;
    }

    // ❗️ Пункт 5: Синхронне оновлення Cooldown
    this.lastTradeClosedAt = Date.now();

    this.currentPosition.status = "closing";
    this.isClosing = true;

    try {
      this.manager.deregisterTrade(this.symbol_ccxt);

      const pos = this.currentPosition;

      const pnlUsd = parseFloat(
        (pos.side === "long"
          ? pos.qty * (exitPrice - pos.entryPrice)
          : pos.qty * (pos.entryPrice - exitPrice)
        ).toFixed(8)
      );

      this.virtualBalance = parseFloat(
        (this.virtualBalance + pnlUsd).toFixed(8)
      );

      if (pnlUsd > 0) this.stats.wins++;
      else this.stats.losses++;
      this.stats.totalPnL += pnlUsd;

      await this.manager.updateGlobalBalanceAtomic(pnlUsd);

      const closedPosition = { status: "closed" };
      this.currentPosition = closedPosition;

      await this.saveState();

      const trade = {
        symbol: this.symbol_ccxt,
        side: pos.side,
        entryTime: pos.entryTime,
        entryPrice: pos.entryPrice,
        exitTime: getLocalTimestamp(),
        exitPrice: exitPrice,
        qty: pos.qty,
        pnlUsd: pnlUsd,
        reason: reason,
        balance: this.virtualBalance,
      };

      const csvTimeout = new Promise((_, reject) =>
        setTimeout(() => reject(new Error("Таймаут 5с для CSV-запису")), 5000)
      );

      this.csvWriteQueue = this.csvWriteQueue
        .then(() =>
          Promise.race([this.csvWriter.writeRecords([trade]), csvTimeout])
        )
        .catch((err) => {
          logError(
            this.prefix,
            `❌ КРИТИЧНА ПОМИЛКА ЧЕРГИ/ЗАПИСУ CSV: ${err.message}`
          );
          return Promise.resolve();
        });

      logInfo(
        this.prefix,
        `\n❌❌❌ ВИХІД: ${reason}! @ ${exitPrice.toFixed(4)}`
      );
      logInfo(
        this.prefix,
        `     PnL: ${pnlUsd.toFixed(
          4
        )} USD. Новий Баланс Бота: ${this.virtualBalance.toFixed(2)}`
      );
    } finally {
      this.isClosing = false;

      if (this.ws_ticks) {
        this.ws_ticks.terminate();
        this.ws_ticks = null;
      }

      if (this.isStopping) {
        await this.shutdown();
      }
    }
  }

  // --- WSS Тіків ---
  startTickWatcher() {
    if (this.isStopping) return;

    if (this.ws_ticks && this.ws_ticks.readyState !== WebSocket.CLOSED) {
      this.ws_ticks.terminate();
    }

    logDebug(this.prefix, `[WSS @aggTrade]: WSS Тіків активовано.`);
    const url = `${WS_FUTURES_URL}/${this.symbol_ws}@aggTrade`;
    this.ws_ticks = new WebSocket(url);

    this.ws_ticks.on("message", this.onTickMessage.bind(this));
    this.ws_ticks.on("error", (err) => {
      logError(this.prefix, `[WSS @aggTrade]: Помилка: ${err.message}`);
    });

    this.ws_ticks.on("close", () => {
      this.ws_ticks = null;

      if (this.isStopping || this.isResyncing) {
        logDebug(
          this.prefix,
          `[WSS @aggTrade]: WSS Тіків деактивовано (планова зупинка/resync).`
        );
        return;
      }

      if (this.currentPosition.status === "open") {
        logWarn(
          this.prefix,
          `[WSS @aggTrade]: WSS Тіків закрито, АЛЕ позиція відкрита! Fallback Poller активний.`
        );
      }
    });
  }

  onTickMessage(raw) {
    if (this.currentPosition.status !== "open" || this.isClosing) return;

    try {
      const trade = JSON.parse(raw);
      if (!trade.p) return;

      this.jsonParseErrors.ticks = 0;

      const price = parseFloat(trade.p);
      const pos = this.currentPosition;

      if (pos.forceClose) {
        this.closePosition(price, "FORCE_CLOSE (Timeout)");
        return;
      }

      if (pos.side === "long") {
        if (price <= pos.slPrice) this.closePosition(price, "SL (WSS)");
        else if (price >= pos.tpPrice) this.closePosition(price, "TP (WSS)");
      } else if (pos.side === "short") {
        if (price >= pos.slPrice) this.closePosition(price, "SL (WSS)");
        else if (price <= pos.tpPrice) this.closePosition(price, "TP (WSS)");
      }
    } catch (e) {
      logError(this.prefix, `[WSS @aggTrade]: Помилка парсингу: ${e.message}`);
      this.jsonParseErrors.ticks++;
      if (this.jsonParseErrors.ticks > 3) {
        logError(
          this.prefix,
          `[WSS @aggTrade]: Отримано > 3 помилок парсингу поспіль!`
        );
        if (this.ws_ticks) this.ws_ticks.terminate();
      }
    }
  }

  async pollPosition() {
    if (this.currentPosition.status !== "open" || this.isClosing) return;

    try {
      const ticker = await this.fetchTicker_queued();
      const price = ticker.last;
      const pos = this.currentPosition;

      if (!price) return;

      if (pos.forceClose) {
        this.closePosition(price, "FORCE_CLOSE (Poll Timeout)");
        return;
      }

      if (pos.side === "long") {
        if (price <= pos.slPrice) this.closePosition(price, "SL (Fallback)");
        else if (price >= pos.tpPrice)
          this.closePosition(price, "TP (Fallback)");
      } else if (pos.side === "short") {
        if (price >= pos.slPrice) this.closePosition(price, "SL (Fallback)");
        else if (price <= pos.tpPrice)
          this.closePosition(price, "TP (Fallback)");
      }
    } catch (e) {
      logWarn(this.prefix, `⚠️ Помилка Fallback Poller: ${e.message}`);
    }
  }
} // ========== КІНЕЦЬ КЛАСУ StrategyBot ==========

// ========== КЛАС МЕНЕДЖЕРА (V7.2.0 Prod) ==========
class BotManager {
  globalBalance;
  maxTrades;
  activeBots = new Map();
  openTrades = new Set();
  totalPnLFromBots = 0;

  constructor(globalBalance, maxTrades) {
    this.globalBalance = globalBalance;
    this.maxTrades = maxTrades;
  }

  // ❗️ Пункт 10: Атомарне оновлення глобального балансу
  async updateGlobalBalanceAtomic(pnlDelta) {
    return criticalManagerQueue.add(() => {
      this.totalPnLFromBots += pnlDelta;
    });
  }

  updateGlobalBalance(pnlDelta) {
    this.totalPnLFromBots += pnlDelta;
  }

  async loadMarkets_queued() {
    return binanceQueue.add(() =>
      withRetry(() => binance.loadMarkets(), MAX_RETRY_ATTEMPTS, "loadMarkets")
    );
  }
  canOpenNewTrade() {
    return this.openTrades.size < this.maxTrades;
  }
  registerNewTrade(symbol) {
    if (this.openTrades.has(symbol)) {
      logError(
        "[МЕНЕДЖЕР]",
        `❌ Спроба зареєструвати дублікат угоди: ${symbol}`
      );
      return false;
    }

    if (this.openTrades.size >= this.maxTrades) {
      return false;
    }
    this.openTrades.add(symbol);
    logInfo(
      "[МЕНЕДЖЕР]",
      `📈 Угоду зареєстровано. Всього угод: ${this.openTrades.size}/${this.maxTrades}`
    );
    return true;
  }
  deregisterTrade(symbol) {
    if (this.openTrades.has(symbol)) {
      this.openTrades.delete(symbol);
      logInfo(
        "[МЕНЕДЖЕР]",
        `📉 Угоду закрито. Всього угод: ${this.openTrades.size}/${this.maxTrades}`
      );
    }
  }
  removeBot(symbol) {
    this.activeBots.delete(symbol);
    this.deregisterTrade(symbol);
    logInfo(
      "[МЕНЕДЖЕР]",
      `Бот ${symbol} видалений. (Залишилось ботів: ${this.activeBots.size})`
    );
  }

  async refreshHotPairs() {
    logInfo(
      "[МЕНЕДЖЕР]",
      `\n=================================================`
    );
    logInfo(
      "[МЕНЕДЖЕР]",
      `[${getLocalTimestamp()}] 🔄 Оновлення пулу ботів...`
    );

    let newHotPairs;
    try {
      newHotPairs = await getActivePairs();
    } catch (e) {
      logError(
        "[МЕНЕДЖЕР]",
        `Не вдалося отримати пари: ${e.message}. Пропускаємо оновлення.`
      );
      return;
    }

    const newSymbols = new Set(newHotPairs.map((p) => p.symbol_ccxt));
    const currentSymbols = new Set(this.activeBots.keys());

    for (const symbol of currentSymbols) {
      if (!newSymbols.has(symbol)) {
        logInfo("[МЕНЕДЖЕР]", `Пара ${symbol} "охолола". Ініціюємо зупинку...`);
        const bot = this.activeBots.get(symbol);
        if (bot) {
          bot.stop();
        }
      }
    }

    const initialBalancePerBot = this.globalBalance / this.maxTrades;

    for (const pair of newHotPairs) {
      if (
        !currentSymbols.has(pair.symbol_ccxt) &&
        !this.activeBots.has(pair.symbol_ccxt)
      ) {
        logInfo(
          "[МЕНЕДЖЕР]",
          `Знайдено нову "гарячу" пару: ${pair.symbol_ccxt}. Запускаємо...`
        );
        const bot = new StrategyBot(
          pair.symbol_ccxt,
          pair.symbol_ws,
          initialBalancePerBot,
          this
        );
        this.activeBots.set(pair.symbol_ccxt, bot);

        bot.start().catch((e) => {
          logError(
            "[МЕНЕДЖЕР]",
            `❌ Асинхронна помилка запуску бота ${pair.symbol_ccxt}: ${e.message}`
          );
          if (this.activeBots.has(pair.symbol_ccxt)) {
            this.activeBots.delete(pair.symbol_ccxt);
          }
        });
      }
    }

    this.printStats();
  }
  async pollAllOpenPositions() {
    const botsToPoll = Array.from(this.activeBots.values());

    if (botsToPoll.length > 0) {
      logDebug(`[POLLER]: Перевірка ${botsToPoll.length} ботів...`);
      botsToPoll.forEach((bot) => bot.pollPosition());
    }
  }
  printStats() {
    let totalWins = 0;
    let totalLosses = 0;
    let totalPnL = 0;

    for (const bot of this.activeBots.values()) {
      totalWins += bot.stats.wins;
      totalLosses += bot.stats.losses;
      totalPnL += bot.stats.totalPnL;
    }

    const totalTrades = totalWins + totalLosses;
    const winrate = totalTrades > 0 ? (totalWins / totalTrades) * 100 : 0;

    const currentGlobalBalance = this.globalBalance + this.totalPnLFromBots;

    logInfo(
      "[МЕНЕДЖЕР]",
      `Оновлення завершено. Активних ботів: ${this.activeBots.size}`
    );
    logInfo(
      "[МЕНЕДЖЕР]",
      `📈 ЗВІТ: ${totalWins}W / ${totalLosses}L | Winrate: ${winrate.toFixed(
        2
      )}% | PnL: ${totalPnL.toFixed(4)} USD`
    );
    logInfo(
      "[МЕНЕДЖЕР]",
      `💰 Глобальний Баланс: ${currentGlobalBalance.toFixed(2)} USD`
    );
  }

  async run() {
    logInfo("[МЕНЕДЖЕР]", "=================================================");
    logInfo("[МЕНЕДЖЕР]", "  Запуск WSS Бот-Менеджера (V7.2.0 - PRODUCTION)");
    logInfo(
      "[МЕНЕДЖЕР]",
      `  Початковий Глобальний Баланс: ${GLOBAL_BALANCE} USDT`
    );
    logInfo(
      "[МЕНЕДЖЕР]",
      `  🏆 Стратегія: V8-Fixed-NoEMA (30m/5m, 5-bar confirm)`
    );
    logInfo("[МЕНЕДЖЕР]", `  🛡️ Пул: Динамічний сканер V2.5 (Safe Limits)`);
    logInfo(
      "[МЕНЕДЖЕР]",
      `  Архітектура: Атомарність, Retry API, Цілісність Стану`
    );
    logInfo("[МЕНЕДЖЕР]", "=================================================");

    try {
      await this.loadMarkets_queued();
      logInfo("[МЕНЕДЖЕР]", `Ринки завантажено.`);
    } catch (e) {
      logError(
        "[МЕНЕДЖЕР]",
        `❌ Фатальна помилка: Не вдалося завантажити ринки: ${e.message}`
      );
      return;
    }

    try {
      fsSync.mkdirSync(STATE_DIR, { recursive: true });
    } catch (e) {
      console.error(
        `[CRITICAL] Не вдалося створити директорію стану ${STATE_DIR}: ${e.message}`
      );
    }

    const stateFiles = fsSync
      .readdirSync(STATE_DIR)
      .filter((f) => f.startsWith("state_") && f.endsWith(".json"));

    for (const file of stateFiles) {
      try {
        const data = fsSync.readFileSync(`${STATE_DIR}/${file}`, "utf8");
        const state = JSON.parse(data);
        this.totalPnLFromBots += state.stats.totalPnL || 0;
      } catch {
        logWarn(
          "[МЕНЕДЖЕР]",
          `Помилка читання стану з файлу ${file}. Проігноровано.`
        );
      }
    }

    logInfo(
      "[МЕНЕДЖЕР]",
      `💰 Зібраний PnL з попередніх сесій: ${this.totalPnLFromBots.toFixed(
        2
      )} USD`
    );

    await this.refreshHotPairs();
    setInterval(() => this.refreshHotPairs(), REFRESH_INTERVAL_MS);
    setInterval(() => this.pollAllOpenPositions(), FALLBACK_POLL_INTERVAL_MS);
  }
}

// ========== ГОЛОВНИЙ ЗАПУСК (МЕНЕДЖЕР V7.2.0 Prod) ==========
const manager = new BotManager(GLOBAL_BALANCE, MAX_CONCURRENT_TRADES);
manager
  .run()
  .catch((e) => logError("[МЕНЕДЖЕР]", `❌ КРИТИЧНА ПОМИЛКА: ${e.message}`));
