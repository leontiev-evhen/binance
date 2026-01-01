// bot_manager_v34_state_first.js

import ccxt from "ccxt";
import WebSocket from "ws";
import { createObjectCsvWriter } from "csv-writer";
import fs from "fs/promises";
import * as fsSync from "fs";
import { getActivePairs } from "./scanner.js";
import PQueue from "p-queue";
import Decimal from "decimal.js";

// ❗️❗️❗️ ІМПОРТ З ВИДІЛЕНИХ ФАЙЛІВ ❗️❗️❗️
import {
  GLOBAL_BALANCE,
  MAX_CONCURRENT_TRADES,
  REFRESH_INTERVAL_MS,
  MAX_RETRY_ATTEMPTS,
  TF_TREND,
  TF_ENTRY,
  TF_TREND_MS,
  TF_ENTRY_MS,
  RISK_PER_TRADE,
  COMMISSION_RATE,
  CANDLES_TO_FETCH,
  MAX_CANDLES,
  POSITION_TIMEOUT_MS,
  WARMUP_PERIOD,
  ATR_PERIOD,
  ADX_PERIOD,
  STOCH_OVERBOUGHT,
  STOCH_OVERSOLD,
  MAX_CONFIRMATION_MS,
  COOLDOWN_MS,
  RESYNC_COOLDOWN_MS,
  TICK_THROTTLE_MS,
  SHUTDOWN_IO_TIMEOUT_MS,
  JSON_ERROR_COOLDOWN_MS,
  MAX_RESYNC_FAILURES,
  WS_FUTURES_URL,
  CSV_DIR,
  STATE_DIR,
} from "./config.js";
import {
  computeADX,
  computeStoch,
  detectCrossover,
  computeATR,
} from "./indicators.js";
import {
  logDebug,
  logInfo,
  logWarn,
  logError,
  withRetry,
  floorToStep,
  getLocalTimestamp,
} from "./utils.js";

// ========== ГЛОБАЛЬНІ СЕРВІСИ ==========
const binance = new ccxt.binance({
  enableRateLimit: true,
  options: { defaultType: "future" },
});

const managerQueue = new PQueue({ concurrency: 1 });

// ========== КЛАС БОТА (V32/V34 - Без Змін) ==========
// Логіка `loadState` та `registerRestoredTrade` (V31) тут вже коректна.
class StrategyBot {
  symbol_ccxt;
  symbol_ws;
  prefix;

  trendStreamName;
  entryStreamName;
  ticksStreamName;

  virtualBalance;
  stats = { wins: 0, losses: 0, totalPnL: null };
  manager;

  marketLimits = {};
  t_trend_data = {
    times: [],
    highs: [],
    lows: [],
    closes: [],
    atrFast: [],
    adx: [],
  };
  t_entry_data = { times: [], highs: [], lows: [], closes: [] };

  pendingSignal = null;
  currentPosition = { status: "closed" };
  lastTradeClosedAt = 0;
  isStopping = false;
  isResyncing = false;
  isClosing = false;
  isFinalizing = false;
  isOpening = false;

  resyncQueue = new PQueue({ concurrency: 1 });
  lastResyncAt = 0;
  lastTickThrottledAt = 0;
  resyncFailures = 0;

  csvWriter;
  csvWriteQueue = new PQueue({ concurrency: 1 });
  stateWriteQueue = new PQueue({ concurrency: 1 });

  constructor(symbol_ccxt, symbol_ws, initialBalance, manager) {
    this.symbol_ccxt = symbol_ccxt;
    this.symbol_ws = symbol_ws;
    this.prefix = `[${symbol_ccxt}]`;
    this.manager = manager;

    this.trendStreamName = `${this.symbol_ws}@kline_${TF_TREND}`;
    this.entryStreamName = `${this.symbol_ws}@kline_${TF_ENTRY}`;
    this.ticksStreamName = `${this.symbol_ws}@aggTrade`;

    const dateStr = new Date().toISOString().split("T")[0];
    const csvPath = `${CSV_DIR}/trades_v34_${symbol_ccxt.replace(
      "/",
      "_"
    )}_${dateStr}.csv`;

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
  }

  // --- Управління Станом ---
  get stateFilePath() {
    return `${STATE_DIR}/state_${this.symbol_ccxt.replace("/", "_")}.json`;
  }
  get stateBakFilePath() {
    return `${STATE_DIR}/state_${this.symbol_ccxt.replace("/", "_")}.json.bak`;
  }
  get stateTempFilePath() {
    return `${STATE_DIR}/state_${this.symbol_ccxt.replace("/", "_")}.json.tmp`;
  }

  async loadState(initialBalance) {
    const tempPath = this.stateTempFilePath;
    try {
      await fs.access(tempPath);
      logWarn(
        this.prefix,
        "⚠️ Знайдено .tmp файл (попередній збій запису). Видаляю..."
      );
      await fs.unlink(tempPath);
    } catch {
      // ...
    }

    let filePath = this.stateFilePath;
    let stateData = null;

    // 1. Спробувати основний файл
    try {
      stateData = await fs.readFile(filePath, "utf8");
    } catch (e) {
      if (e.code !== "ENOENT") {
        logWarn(
          this.prefix,
          `Помилка читання ${filePath} (не ENOENT), пробую .bak...`
        );
      }
    }

    // 2. Спробувати .bak файл
    if (!stateData) {
      try {
        await fs.access(this.stateBakFilePath);
        logWarn(
          this.prefix,
          "Основний файл стану відсутній. Використовую резервну копію."
        );
        stateData = await fs.readFile(this.stateBakFilePath, "utf8");
        filePath = this.stateBakFilePath;
      } catch (e) {
        if (e.code !== "ENOENT") {
          logWarn(
            this.prefix,
            `Помилка читання .bak (не ENOENT): ${e.message}`
          );
        }
      }
    }

    // 3. Якщо нічого не знайдено
    if (!stateData) {
      logInfo(
        this.prefix,
        "Файли стану не знайдено. Починаю з початкового балансу."
      );
      this.virtualBalance = new Decimal(initialBalance);
      this.stats = { wins: 0, losses: 0, totalPnL: new Decimal(0) };
      return;
    }

    // 4. Парсинг
    try {
      const state = JSON.parse(stateData);

      this.virtualBalance = new Decimal(state.virtualBalance || initialBalance);

      const totalPnLStr = state.stats?.totalPnL?.toString?.() ?? "0";
      this.stats = {
        wins: state.stats?.wins || 0,
        losses: state.stats?.losses || 0,
        totalPnL: new Decimal(totalPnLStr),
      };

      this.lastTradeClosedAt = state.lastTradeClosedAt || 0;

      if (state.currentPosition && state.currentPosition.status === "open") {
        this.currentPosition = state.currentPosition;

        // ❗️ V31 FIX: Негайно реєструємо відновлену угоду у Менеджері
        // Це спрацює під час V34 `loadAllStatesAndBots`
        this.manager.registerRestoredTrade(this.symbol_ccxt);

        const entryTimeMs = new Date(this.currentPosition.entryTime).getTime();
        if (this.manager.getTimestamp() - entryTimeMs > POSITION_TIMEOUT_MS) {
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
            `⚠️ ВІДНОВЛЕНО відкриту позицію: ${this.currentPosition.side.toUpperCase()} @ ${
              this.currentPosition.entryPrice
            } SL/TP...`
          );
        }
      } else {
        this.currentPosition = { status: "closed" };
      }

      if (state.pendingSignal) {
        const signalAge =
          this.manager.getTimestamp() - (state.pendingSignal.triggeredAt || 0);

        if (
          typeof state.pendingSignal.triggeredAt !== "number" ||
          !isFinite(signalAge)
        ) {
          logWarn(this.prefix, "Виявлено 'битий' pendingSignal. Ігнорується.");
          this.pendingSignal = null;
        } else if (signalAge < MAX_CONFIRMATION_MS) {
          this.pendingSignal = state.pendingSignal;
          logWarn(
            this.prefix,
            `⚠️ ВІДНОВЛЕНО 'pendingSignal' (${this.pendingSignal.side})`
          );
        } else {
          logInfo(this.prefix, "ℹ️ Старий 'pendingSignal' видалено (таймаут).");
        }
      }
    } catch (e) {
      logError(
        this.prefix,
        `Помилка парсингу стану (${filePath}): ${e.message}.`
      );
      logError(this.prefix, `Перейменовую пошкоджений файл у .corrupt...`);
      try {
        await fs.rename(filePath, filePath + ".corrupt");
      } catch (renameErr) {
        logError(
          this.prefix,
          `Не вдалося перейменувати пошкоджений файл: ${renameErr.message}`
        );
      }

      logError(this.prefix, "Починаю з початкового балансу.");
      this.virtualBalance = new Decimal(initialBalance);
      this.stats = { wins: 0, losses: 0, totalPnL: new Decimal(0) };
    }
  }

  async saveState() {
    if (this.isStopping && this.isFinalizing) return Promise.resolve();

    const state = {
      virtualBalance: this.virtualBalance.toFixed(8),
      stats: {
        wins: this.stats.wins,
        losses: this.stats.losses,
        totalPnL: this.stats.totalPnL.toFixed(8),
      },
      currentPosition: this.currentPosition,
      lastTradeClosedAt: this.lastTradeClosedAt,
      pendingSignal: this.pendingSignal,
    };

    const stateData = JSON.stringify(state, null, 2);
    const tempPath = this.stateTempFilePath;
    const mainPath = this.stateFilePath;
    const bakPath = this.stateBakFilePath;

    return this.stateWriteQueue
      .add(
        async ({ signal }) => {
          if (signal?.aborted)
            throw new Error("StateWrite task timed out before start");

          await fs.writeFile(tempPath, stateData);

          const fd = fsSync.openSync(tempPath, "r+");
          fsSync.fsyncSync(fd);
          fsSync.closeSync(fd);

          if (signal?.aborted)
            throw new Error("StateWrite task timed out after fsync");

          try {
            const mainData = await fs.readFile(mainPath, "utf8");
            JSON.parse(mainData);
            await fs.copyFile(mainPath, bakPath);
          } catch (e) {
            logWarn(
              this.prefix,
              `⚠️ Пропущено копіювання в .bak: ${e.message.slice(0, 50)}...`
            );
          }

          await fs.rename(tempPath, mainPath);
        },
        { signal: AbortSignal.timeout(SHUTDOWN_IO_TIMEOUT_MS) }
      )
      .catch((e) => {
        logError(
          this.prefix,
          `Фатальна помилка збереження стану: ${e.message}`
        );
      });
  }

  async writeTradeToCsv(tradeData) {
    if (this.isStopping && this.isFinalizing) return Promise.resolve();

    return this.csvWriteQueue
      .add(
        async ({ signal }) => {
          if (signal?.aborted)
            throw new Error("CsvWrite task timed out before start");

          try {
            await fs.access(this.csvWriter.path);
          } catch {
            logWarn(this.prefix, `⚠️ CSV файл зник. Перестворюю writer.`);

            const dateStr = new Date().toISOString().split("T")[0];
            const csvPath = `${CSV_DIR}/trades_v34_${this.symbol_ccxt.replace(
              "/",
              "_"
            )}_${dateStr}.csv`;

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
              append: true,
            });
          }
          await this.csvWriter.writeRecords([tradeData]);
        },
        { signal: AbortSignal.timeout(SHUTDOWN_IO_TIMEOUT_MS) }
      )
      .catch((e) => {
        logError(this.prefix, `Помилка запису CSV: ${e.message}`);
      });
  }

  // --- Управління WSS та Ticks ---
  getRequiredStreams() {
    const streams = [
      `${this.symbol_ws}@kline_${TF_TREND}`,
      `${this.symbol_ws}@kline_${TF_ENTRY}`,
    ];
    if (this.currentPosition.status === "open") {
      streams.push(`${this.symbol_ws}@aggTrade`);
    }
    return streams;
  }

  onWsMessage(data) {
    try {
      this.resyncFailures = 0;
      const stream = data.stream;

      if (stream === this.trendStreamName) {
        if (!data?.data?.k) return;
        if (
          data.data.e === "kline" &&
          data.data.k.i === TF_TREND &&
          data.data.k.x === true
        ) {
          this.onTrendCandle(data.data.k);
        }
      } else if (stream === this.entryStreamName) {
        if (!data?.data?.k) return;
        if (
          data.data.e === "kline" &&
          data.data.k.i === TF_ENTRY &&
          data.data.k.x === true
        ) {
          this.onEntryCandle(data.data.k);
        }
      } else if (stream === this.ticksStreamName) {
        if (data.data.e === "aggTrade" && data.data.p) {
          this.onTick(parseFloat(data.data.p));
        }
      }
    } catch (err) {
      logError(this.prefix, `Помилка обробки WS повідомлення: ${err.message}`);
      logDebug(this.prefix, err.stack);
    }
  }

  // --- Ініціалізація та Завершення ---

  async validatePendingSignalOnStartup() {
    if (!this.pendingSignal) return;

    logInfo(this.prefix, "Перевірка 'pendingSignal' після перезапуску...");
    try {
      const ohlcv = await withRetry(
        () => binance.fetchOHLCV(this.symbol_ccxt, TF_ENTRY, undefined, 2),
        3,
        "validatePendingSignal"
      );
      if (!ohlcv || ohlcv.length < 1) {
        logError(
          this.prefix,
          "Не вдалося отримати 5m свічки для валідації 'pendingSignal'."
        );
        return;
      }
      const lastCandleStartTime = ohlcv.at(-1)[0];
      const signalTime = this.pendingSignal.triggeredAt;

      if (lastCandleStartTime > signalTime) {
        logWarn(
          this.prefix,
          `Сигнал 'pendingSignal' (${this.pendingSignal.side}) пропущено (нова 5m свічка вже почалася). Анулюю...`
        );
        this.pendingSignal = null;
        await this.saveState();
      } else {
        logInfo(this.prefix, "'pendingSignal' все ще актуальний.");
      }
    } catch (e) {
      logError(this.prefix, `Помилка валідації 'pendingSignal': ${e.message}`);
    }
  }

  async start() {
    logInfo(this.prefix, "🚀 Запуск бота...");
    try {
      logInfo(
        this.prefix,
        `💡 Екземпляр бота ЗАВАНТАЖЕНО (Баланс: ${this.virtualBalance.toFixed(
          2
        )} USD, PnL: ${this.stats.totalPnL.toFixed(2)} USD)`
      );

      await this.warmUp();

      if (
        this.currentPosition.status === "open" &&
        this.currentPosition.forceClose
      ) {
        logWarn(
          this.prefix,
          `🔥 Позиція 'forceClose' (старше 8 годин). Негайне закриття...`
        );
        let price;
        try {
          const ticker = await withRetry(
            () => this.manager.fetchTicker(this.symbol_ccxt),
            3,
            "forceClose-fetchTicker"
          );
          price = ticker.last;
          if (!price) throw new Error("Ticker не повернув ціну");
        } catch (e) {
          logError(
            this.prefix,
            `Помилка отримання ціни для forceClose: ${e.message}. Закриття за entryPrice...`
          );
          price = this.currentPosition.entryPrice;
        }
        await this.closePaperTrade(price.toString(), "FORCE_CLOSE (Startup)");
      }

      if (this.pendingSignal) {
        await this.validatePendingSignalOnStartup();
      }
    } catch (e) {
      logError(this.prefix, `❌ Помилка прогріву: ${e.message}`);
      this.shutdown();
    }
  }

  async resync(reason = "Unknown") {
    const WARMUP_TIMEOUT = 30000;

    if (this.isResyncing || this.isStopping) {
      logDebug(
        this.prefix,
        `Resync (${reason}) проігноровано (вже запущено або зупинено).`
      );
      return;
    }
    this.isResyncing = true;
    logWarn(this.prefix, `Встановлено Resync-lock (${reason}).`);

    try {
      await this.resyncQueue.add(async () => {
        if (this.isStopping) return;

        logWarn(this.prefix, `🔄 Resyncing... (Reason: ${reason})`);
        this.lastResyncAt = this.manager.getTimestamp();

        this.resyncFailures++;
        if (this.resyncFailures > MAX_RESYNC_FAILURES) {
          logError(
            this.prefix,
            `❌ Забагато помилок resync (${this.resyncFailures}). Примусове вимкнення бота.`
          );
          this.shutdown();
          return;
        }

        try {
          const warmupPromise = this.warmUp();
          const timeoutPromise = new Promise((_, reject) =>
            setTimeout(
              () => reject(new Error(`Resync warmUp() timeout`)),
              WARMUP_TIMEOUT
            )
          );
          await Promise.race([warmupPromise, timeoutPromise]);
          logInfo(this.prefix, "✅ Resync complete.");
        } catch (e) {
          logError(this.prefix, `❌ Помилка Resync/warmUp: ${e.message}.`);
        }
      });
    } finally {
      logWarn(this.prefix, "Resync-lock знято.");
      this.isResyncing = false;
    }
  }

  async warmUp() {
    const markets = await withRetry(
      () => this.manager.getMarkets(),
      MAX_RETRY_ATTEMPTS,
      "warmUp-getMarkets"
    );
    if (!markets[this.symbol_ccxt] || !markets[this.symbol_ccxt].limits) {
      throw new Error(
        `Ринок ${this.symbol_ccxt} не знайдено або відсутні 'limits'.`
      );
    }
    this.marketLimits = markets[this.symbol_ccxt].limits;
    const ohlcvTrend = await withRetry(
      () =>
        binance.fetchOHLCV(
          this.symbol_ccxt,
          TF_TREND,
          undefined,
          CANDLES_TO_FETCH
        ),
      MAX_RETRY_ATTEMPTS,
      "warmUp-fetchOHLCV-Trend"
    );
    if (ohlcvTrend.length < WARMUP_PERIOD) {
      throw new Error(`Недостатньо 30m даних (отримано ${ohlcvTrend.length})`);
    }
    const ohlcvEntry = await withRetry(
      () =>
        binance.fetchOHLCV(
          this.symbol_ccxt,
          TF_ENTRY,
          undefined,
          CANDLES_TO_FETCH
        ),
      MAX_RETRY_ATTEMPTS,
      "warmUp-fetchOHLCV-Entry"
    );
    if (ohlcvEntry.length < WARMUP_PERIOD) {
      throw new Error(`Недостатньо 5m даних (отримано ${ohlcvEntry.length})`);
    }
    this.t_trend_data = {
      times: [],
      highs: [],
      lows: [],
      closes: [],
      atrFast: [],
      adx: [],
    };
    ohlcvTrend.forEach((c) =>
      this.updateCandleData(this.t_trend_data, c.slice(0, 5), TF_TREND_MS, true)
    );
    this.t_entry_data = { times: [], highs: [], lows: [], closes: [] };
    ohlcvEntry.forEach((c) =>
      this.updateCandleData(this.t_entry_data, c.slice(0, 5), TF_ENTRY_MS, true)
    );
    this.recalculateIndicators();
    logInfo(this.prefix, "✅ Прогрів завершено. Індикатори розраховано.");
  }

  async shutdown() {
    if (this.isStopping) return;
    this.isStopping = true;
    logInfo(this.prefix, "🔌 Повне вимкнення...");

    this.isFinalizing = true;

    const ioTimeout = (ms) =>
      new Promise((_, reject) =>
        setTimeout(async () => {
          reject(new Error(`Таймаут I/O ${ms}ms`));
        }, ms)
      );

    try {
      logDebug(
        this.prefix,
        `Очікуємо завершення stateQueue (max ${SHUTDOWN_IO_TIMEOUT_MS}ms)...`
      );
      await Promise.race([
        this.stateWriteQueue.onIdle(),
        ioTimeout(SHUTDOWN_IO_TIMEOUT_MS),
      ]);
    } catch (e) {
      logError(this.prefix, `Помилка/таймаут stateWriteQueue: ${e.message}`);
      this.stateWriteQueue.clear();
    }

    try {
      logDebug(
        this.prefix,
        `Очікуємо завершення csvQueue (max ${SHUTDOWN_IO_TIMEOUT_MS}ms)...`
      );
      await Promise.race([
        this.csvWriteQueue.onIdle(),
        ioTimeout(SHUTDOWN_IO_TIMEOUT_MS),
      ]);

      if (
        this.csvWriter &&
        this.csvWriter.stream &&
        typeof this.csvWriter.stream.end === "function"
      ) {
        this.csvWriter.stream.end();
        logDebug(this.prefix, "CSV-стрім закрито.");
      }
    } catch (e) {
      logError(this.prefix, `Помилка/таймаут csvWriteQueue: ${e.message}`);
      this.csvWriteQueue.clear();
    }

    this.manager.removeBot(this.symbol_ccxt);
  }

  // --- ЛОГІКА СТРАТЕГІЇ ---

  recalculateIndicators() {
    const atr = computeATR(
      this.t_trend_data.highs,
      this.t_trend_data.lows,
      this.t_trend_data.closes,
      ATR_PERIOD
    );
    this.t_trend_data.atrFast = atr;
    const { adx } = computeADX(
      this.t_trend_data.highs,
      this.t_trend_data.lows,
      this.t_trend_data.closes,
      ADX_PERIOD
    );
    this.t_trend_data.adx = adx;
  }

  updateCandleData(dataStore, klineData, tf_ms, isWarmingUp = false) {
    if (this.isResyncing && !isWarmingUp) {
      logDebug(this.prefix, `[updateCandleData]: Пропущено (isResyncing=true)`);
      return;
    }
    const k_t = klineData[0],
      k_h = klineData[2],
      k_l = klineData[3],
      k_c = klineData[4];
    if (!isFinite(k_t) || !isFinite(k_h) || !isFinite(k_l) || !isFinite(k_c)) {
      logWarn(this.prefix, `Отримано невалідні дані свічки (NaN).`);
      return;
    }
    const lastTime = dataStore.times.at(-1);
    if (lastTime && k_t <= lastTime) {
      return;
    }

    if (!isWarmingUp && lastTime && k_t - lastTime > tf_ms * 1.5) {
      logError(
        this.prefix,
        `Виявлено ГЕП даних! (Gap: ${Math.floor(
          (k_t - lastTime) / 60000
        )} min).`
      );

      if (
        this.manager.getTimestamp() - this.lastResyncAt <
        RESYNC_COOLDOWN_MS
      ) {
        logWarn(this.prefix, "Resync проігноровано (cooldown 1 хв).");
      } else {
        this.resync("Gap detected");
        return;
      }
    }

    dataStore.times.push(k_t);
    dataStore.highs.push(k_h);
    dataStore.lows.push(k_l);
    dataStore.closes.push(k_c);

    if (dataStore === this.t_trend_data && !isWarmingUp) {
      this.recalculateIndicators();
    }
    while (dataStore.times.length > MAX_CANDLES) {
      dataStore.times.shift();
      dataStore.highs.shift();
      dataStore.lows.shift();
      dataStore.closes.shift();
    }
    if (dataStore === this.t_trend_data) {
      while (dataStore.atrFast.length > MAX_CANDLES) dataStore.atrFast.shift();
      while (dataStore.adx.length > MAX_CANDLES) dataStore.adx.shift();
    }
  }

  async onTrendCandle(k) {
    if (this.isResyncing || this.isStopping) return;
    const klineData = [
      k.t,
      parseFloat(k.o),
      parseFloat(k.h),
      parseFloat(k.l),
      parseFloat(k.c),
    ];
    logDebug(
      this.prefix,
      `--- Оновлення ${TF_TREND}: ${getLocalTimestamp(klineData[0])} ---`
    );
    this.updateCandleData(this.t_trend_data, klineData, TF_TREND_MS);

    if (
      this.currentPosition.status === "open" ||
      this.pendingSignal ||
      this.isOpening
    )
      return;
    if (this.manager.getTimestamp() - this.lastTradeClosedAt < COOLDOWN_MS)
      return;

    if (this.virtualBalance.isNegative() || this.virtualBalance.isZero()) {
      logWarn(
        this.prefix,
        `⚪️ Пропуск: Недостатній баланс (${this.virtualBalance.toFixed(
          2
        )} USD).`
      );
      return;
    }

    if (!this.manager.canOpenNewTrade()) {
      return;
    }

    if (this.t_trend_data.times.length < WARMUP_PERIOD) return;
    const adxVal = this.t_trend_data.adx.at(-1);
    const atrVal = this.t_trend_data.atrFast.at(-1);
    if (!isFinite(atrVal) || atrVal <= Number.EPSILON || !isFinite(adxVal)) {
      logWarn(
        this.prefix,
        `⚪️ Пропуск: Невалідний ATR (${atrVal}) або ADX (${adxVal})`
      );
      return;
    }
    const stochTrend = computeStoch(
      this.t_trend_data.highs,
      this.t_trend_data.lows,
      this.t_trend_data.closes
    );

    if (!stochTrend?.K?.length || !stochTrend?.D?.length) {
      logDebug(this.prefix, "Пропуск (недостатньо даних для Stoch Trend).");
      return;
    }

    const crossTrend = detectCrossover(stochTrend.K, stochTrend.D);
    const kTrend = stochTrend.K.at(-1);
    const dTrend = stochTrend.D.at(-1);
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
        id: this.manager.getTimestamp(),
        side: signalSide,
        atr: atrVal,
        adx: adxVal,
        signalTime: k.t,
        triggeredAt: this.manager.getTimestamp(),
      };
      await this.saveState();
      logInfo(
        this.prefix,
        `🔔 ${TF_TREND} СИГНАL: ${signalSide.toUpperCase()}! Очікуємо ${TF_ENTRY}...`
      );
    }
  }

  async onEntryCandle(k) {
    if (this.isResyncing || this.isStopping) return;
    const klineData = [
      k.t,
      parseFloat(k.o),
      parseFloat(k.h),
      parseFloat(k.l),
      parseFloat(k.c),
    ];
    this.updateCandleData(this.t_entry_data, klineData, TF_ENTRY_MS);

    if (
      this.currentPosition.status === "open" ||
      !this.pendingSignal ||
      this.isOpening
    )
      return;

    const signalId = this.pendingSignal.id;

    if (this.manager.getTimestamp() - this.lastTradeClosedAt < COOLDOWN_MS)
      return;

    if (
      this.manager.getTimestamp() - this.pendingSignal.triggeredAt >
      MAX_CONFIRMATION_MS
    ) {
      logInfo(
        this.prefix,
        `⚪️ Вхід скасовано (таймаут ${
          MAX_CONFIRMATION_MS / 60000
        } хв) [${signalId}]`
      );
      this.pendingSignal = null;
      await this.saveState();
      return;
    }
    if (this.t_entry_data.times.length < WARMUP_PERIOD) {
      return;
    }

    const stoch5 = computeStoch(
      this.t_entry_data.highs,
      this.t_entry_data.lows,
      this.t_entry_data.closes
    );

    if (!stoch5?.K?.length || !stoch5?.D?.length) {
      logDebug(this.prefix, "Пропуск (недостатньо даних для Stoch Entry).");
      return;
    }

    const cross5 = detectCrossover(stoch5.K, stoch5.D);

    if (!this.pendingSignal || this.pendingSignal.id !== signalId) {
      logWarn(
        this.prefix,
        `⚪️ Вхід скасовано (сигнал [${signalId}] був перезаписаний)`
      );
      return;
    }

    const confirmationFound =
      (this.pendingSignal.side === "long" && cross5 === "bull") ||
      (this.pendingSignal.side === "short" && cross5 === "bear");

    if (confirmationFound) {
      logInfo(
        this.prefix,
        `   ✅ ${TF_ENTRY} Stoch Crossover ЗНАЙДЕНО! [${signalId}] (${cross5})`
      );
      this.isOpening = true;
      await this.openPaperTrade(k.c.toString());
    }
  }

  async onTick(priceNumber) {
    if (
      this.currentPosition.status !== "open" ||
      this.isStopping ||
      this.isResyncing ||
      this.isClosing
    ) {
      return;
    }
    if (
      this.manager.getTimestamp() - this.lastTickThrottledAt <
      TICK_THROTTLE_MS
    ) {
      return;
    }
    this.lastTickThrottledAt = this.manager.getTimestamp();

    const { side } = this.currentPosition;
    const decInitialSL = new Decimal(this.currentPosition.initialSL);
    const decTp1 = new Decimal(this.currentPosition.tp1);
    const decPrice = new Decimal(priceNumber);

    let exitPriceStr = null;
    let reason = "";

    if (side === "long") {
      if (decPrice.lessThanOrEqualTo(decInitialSL)) {
        exitPriceStr = this.currentPosition.initialSL;
        reason = "SL";
      } else if (decPrice.greaterThanOrEqualTo(decTp1)) {
        exitPriceStr = this.currentPosition.tp1;
        reason = "TP1";
      }
    } else {
      // short
      if (decPrice.greaterThanOrEqualTo(decInitialSL)) {
        exitPriceStr = this.currentPosition.initialSL;
        reason = "SL";
      } else if (decPrice.lessThanOrEqualTo(decTp1)) {
        exitPriceStr = this.currentPosition.tp1;
        reason = "TP1";
      }
    }

    if (exitPriceStr !== null) {
      if (this.isClosing) return;
      this.isClosing = true;
      await this.closePaperTrade(exitPriceStr, reason);
    }
  }

  async openPaperTrade(entryPriceStr) {
    try {
      if (this.currentPosition.status === "open" || !this.pendingSignal) return;
      if (this.isStopping) {
        this.pendingSignal = null;
        await this.saveState();
        return;
      }

      const { side, atr, adx, id: signalId } = this.pendingSignal;

      const decEntryPrice = new Decimal(entryPriceStr);
      const decAtr = new Decimal(atr);
      const decAdx = new Decimal(adx);

      if (
        decEntryPrice.isNaN() ||
        decEntryPrice.isZero() ||
        decEntryPrice.isNegative()
      ) {
        logWarn(
          this.prefix,
          `⚪️ Вхід скасовано [${signalId}]: Невалідний entryPrice (${entryPriceStr}).`
        );
        this.pendingSignal = null;
        await this.saveState();
        return;
      }

      if (decAtr.isZero() || decAtr.isNegative() || decAdx.isNaN()) {
        logWarn(
          this.prefix,
          `⚪️ Вхід скасовано [${signalId}]: Невалідний ATR (${atr}) або ADX (${adx}).`
        );
        this.pendingSignal = null;
        await this.saveState();
        return;
      }

      let decSlMult = new Decimal("2.0");
      if (decAdx.greaterThan(35)) decSlMult = new Decimal("1.5");
      else if (decAdx.lessThan(20)) decSlMult = new Decimal("2.5");

      let decRrMultiplier = new Decimal("1.5");
      if (decAdx.greaterThan(35)) decRrMultiplier = new Decimal("3.0");
      else if (decAdx.greaterThan(25)) decRrMultiplier = new Decimal("2.0");

      const decSlDistance = decSlMult.times(decAtr);
      const decTpDistance = decSlDistance.times(decRrMultiplier);

      const decInitialSL =
        side === "long"
          ? decEntryPrice.minus(decSlDistance)
          : decEntryPrice.plus(decSlDistance);

      const decTp1 =
        side === "long"
          ? decEntryPrice.plus(decTpDistance)
          : decEntryPrice.minus(decTpDistance);

      const decPerUnitRisk = decEntryPrice.minus(decInitialSL).abs();

      if (decPerUnitRisk.isZero()) {
        logWarn(
          this.prefix,
          `⚪️ Вхід скасовано [${signalId}]: Нульовий ризик.`
        );
        this.pendingSignal = null;
        await this.saveState();
        return;
      }

      if (!this.manager.registerNewTrade(this.symbol_ccxt)) {
        logWarn(
          this.prefix,
          `Вхід скасовано [${signalId}] (Менеджер відхилив, ліміт ${MAX_CONCURRENT_TRADES} угод ЗАЙНЯТО).`
        );
        this.pendingSignal = null;
        await this.saveState();
        return;
      }

      const usdRisk = this.virtualBalance.times(RISK_PER_TRADE);
      const qty_total_dec = usdRisk.div(decPerUnitRisk);

      const { amount, cost } = this.marketLimits;
      const minQty = amount && isFinite(amount.min) ? amount.min : 0;
      const step = amount && isFinite(amount.step) ? amount.step : 0.001;
      const minNotional = cost && isFinite(cost.min) ? cost.min : 5.0;

      const finalQty = floorToStep(qty_total_dec, step);
      const decFinalQty = new Decimal(finalQty);

      const notionalValue = decFinalQty.times(decEntryPrice);

      if (decFinalQty.lessThan(minQty) || notionalValue.lessThan(minNotional)) {
        logWarn(
          this.prefix,
          `⚠️ Вхід скасовано [${signalId}] (недостатній розмір)`
        );
        logWarn(
          this.prefix,
          `   Qty: ${finalQty} (min: ${minQty}), Notional: ${notionalValue.toFixed(
            4
          )} (min: ${minNotional})`
        );
        this.manager.deregisterTrade(this.symbol_ccxt);
        this.pendingSignal = null;
        await this.saveState();
        return;
      }

      this.currentPosition = {
        status: "open",
        side,
        entryPrice: decEntryPrice.toFixed(),
        initialSL: decInitialSL.toFixed(),
        tp1: decTp1.toFixed(),
        qty_total: finalQty,
        entryTime: getLocalTimestamp(this.manager.getTimestamp()),
        debug: {
          adx: decAdx.toFixed(2),
          slMult: decSlMult.toFixed(2),
          rrMultiplier: decRrMultiplier.toFixed(2),
        },
      };
      this.pendingSignal = null;

      this.manager.triggerWSSUpdate();

      logInfo(
        this.prefix,
        `✅📈 ВХІД ${side.toUpperCase()} @ ${decEntryPrice.toFixed(
          4
        )} | SL: ${decInitialSL.toFixed(4)}, TP: ${decTp1.toFixed(
          4
        )} | Qty: ${finalQty}`
      );
      logDebug(
        this.prefix,
        `   (ADX: ${decAdx.toFixed(2)}, SL_Mult: ${decSlMult.toFixed(
          2
        )}, RR_Mult: ${decRrMultiplier.toFixed(2)})`
      );

      await this.saveState();
    } finally {
      this.isOpening = false;
    }
  }

  async closePaperTrade(exitPriceStr, reason) {
    if (this.currentPosition.status !== "open") {
      logWarn(
        this.prefix,
        `Пропуск closePaperTrade: (status=${this.currentPosition.status})`
      );
      this.isClosing = false;
      return;
    }

    try {
      const {
        side,
        entryPrice: entryPriceStr,
        qty_total,
        entryTime,
      } = this.currentPosition;

      const decQty = new Decimal(qty_total);
      const decEntry = new Decimal(entryPriceStr);
      const decExit = new Decimal(exitPriceStr);

      let grossPnlDec;
      if (side === "long") {
        grossPnlDec = decQty.times(decExit.minus(decEntry));
      } else {
        grossPnlDec = decQty.times(decEntry.minus(decExit));
      }

      const entryNotional = decEntry.times(decQty);
      const exitNotional = decExit.times(decQty);
      const commissionDec = entryNotional
        .plus(exitNotional)
        .times(COMMISSION_RATE);

      const netPnlDec = grossPnlDec.minus(commissionDec);

      this.virtualBalance = this.virtualBalance.plus(netPnlDec);

      const tradeData = {
        symbol: this.symbol_ccxt,
        side,
        entryTime,
        entryPrice: entryPriceStr,
        exitTime: getLocalTimestamp(this.manager.getTimestamp()),
        exitPrice: exitPriceStr,
        qty: qty_total,
        pnlUsd: netPnlDec.toFixed(8),
        reason,
        balance: this.virtualBalance.toFixed(8),
      };

      if (netPnlDec.isPositive()) {
        this.stats.wins++;
        logInfo(
          this.prefix,
          `✅📉 ВИХІД (${reason}) @ ${decExit.toFixed(
            4
          )} | Net PnL: +${netPnlDec.toFixed(
            2
          )} USD (Comm: ${commissionDec.toFixed(
            2
          )}) | Баланс: ${this.virtualBalance.toFixed(2)}`
        );
      } else {
        this.stats.losses++;
        logError(
          this.prefix,
          `❌📉 ВИХІД (${reason}) @ ${decExit.toFixed(
            4
          )} | Net PnL: ${netPnlDec.toFixed(
            2
          )} USD (Comm: ${commissionDec.toFixed(
            2
          )}) | Баланс: ${this.virtualBalance.toFixed(2)}`
        );
      }

      this.stats.totalPnL = this.stats.totalPnL.plus(netPnlDec);

      this.currentPosition = { status: "closed" };
      this.lastTradeClosedAt = this.manager.getTimestamp();

      this.manager.triggerWSSUpdate();

      await this.saveState();
      await this.writeTradeToCsv(tradeData);

      this.manager.deregisterTrade(this.symbol_ccxt);

      this.manager.registerTradeClose(netPnlDec);
    } catch (e) {
      logError(this.prefix, `Критична помилка у closePaperTrade: ${e.message}`);
    } finally {
      this.isClosing = false;
    }

    if (this.isStopping) {
      this.shutdown();
    }
  }
}

// ========== КЛАС МЕНЕДЖERA (V34 STATE-FIRST) ==========
class BotManager {
  bots = new Map();
  globalPnl;
  totalWins = 0;
  totalLosses = 0;
  markets = null;
  openTrades = new Set();

  ws = null;
  wsReconnectAttempts = 0;
  wsReconnectTimer = null;
  currentStreams = new Set();
  jsonParseErrors = 0;
  lastJsonErrorAt = 0;

  serverTimeOffset = 0;

  constructor() {
    logInfo("[МЕНЕДЖЕР]", "=================================================");
    logInfo(
      "[МЕНЕДЖЕР]",
      "   Запуск WSS Бот-Менеджера (V34.0.0 - STATE-FIRST LOAD)"
    ); // ❗️ V34
    logInfo(
      "[МЕНЕДЖЕР]",
      `   Початковий Глобальний БаЛанс: ${GLOBAL_BALANCE} USDT`
    );
    logInfo(
      "[МЕНЕДЖЕР]",
      "   🏆 СТРАТЕГІЯ: V8_DynamicRR (30m Stoch + 5m Stoch + ADX Risk)"
    );
    logInfo("[МЕНЕДЖЕР]", "   🛡️ Пул: Динамічний сканер V3.0 (Diversified)");
    logInfo(
      "[МЕНЕДЖЕР]",
      "   Архітектура: V34 (State-First + Persistent Stats + Hardened)"
    ); // ❗️ V34
    logInfo("[МЕНЕДЖЕР]", "=================================================");
  }

  // ❗️ V34 FIX: Повністю перероблена логіка ініціалізації
  async initialize() {
    try {
      logInfo("[МЕНЕДЖЕР]", "Перевірка/створення директорій...");
      await fs.mkdir(CSV_DIR, { recursive: true });
      await fs.mkdir(STATE_DIR, { recursive: true });

      await this.syncTime();
      this.markets = await withRetry(
        () => binance.loadMarkets(),
        MAX_RETRY_ATTEMPTS,
        "Manager-loadMarkets"
      );
      logInfo("[МЕНЕДЖЕР]", "Ринки завантажено.");

      // 1. ❗️ V34: Спочатку завантажуємо ВСІ стани (включаючи "зомбі").
      //    Цей метод також збирає PnL/Stats (V32)
      //    та реєструє активні угоди (V31).
      await this.loadAllStatesAndBots();

      logInfo("[МЕНЕДЖЕР]", "--- Первинне завантаження стану завершено ---");

      // 2. ❗️ V34: Запускаємо refreshBotPool ВПЕРШЕ,
      //    вже знаючи про всі "зомбі" з кроку 1.
      await this.refreshBotPool();

      // 3. Встановлюємо регулярний цикл
      setInterval(() => this.refreshBotPool(), REFRESH_INTERVAL_MS);
    } catch (e) {
      logError("[МЕНЕДЖЕР]", `Фатальна помилка ініціалізації: ${e.message}`);
      process.exit(1);
    }
  }

  async syncTime() {
    try {
      const serverTime = await withRetry(
        () => binance.fetchTime(),
        3,
        "fetchTime"
      );
      this.serverTimeOffset = serverTime - Date.now();
      logInfo(
        "[МЕНЕДЖЕР]",
        `Синхронізація часу: Відхилення ${this.serverTimeOffset}ms.`
      );
    } catch {
      logError("[МЕНЕДЖЕР]", `Не вдалося синхронізувати час. Відхилення = 0.`);
      this.serverTimeOffset = 0;
    }
  }

  getTimestamp() {
    return Date.now() + this.serverTimeOffset;
  }

  // ❗️ V34 FIX: НОВИЙ метод, який поєднує V32 і V34
  async loadAllStatesAndBots() {
    logInfo(
      "[МЕНЕДЖЕР]",
      "Завантаження PnL та ВІДНОВЛЕННЯ ВСІХ активних угод зі стану..."
    );
    const balancePerSlot = GLOBAL_BALANCE / MAX_CONCURRENT_TRADES;

    let collectedPnl = new Decimal(0);
    let collectedWins = 0;
    let collectedLosses = 0;

    let stateFiles = [];
    try {
      stateFiles = await fs.readdir(STATE_DIR);
    } catch {
      logWarn(
        "[МЕНЕДЖЕР]",
        "Директорія стану відсутня або не читається, починаємо з нуля."
      );
      this.globalPnl = new Decimal(0);
      return;
    }

    for (const file of stateFiles) {
      if (
        file.endsWith(".json") &&
        !file.endsWith(".bak") &&
        !file.endsWith(".tmp")
      ) {
        let state = null;
        let symbol_ccxt = null;
        try {
          // Витягуємо символ з імені файлу (state_BTC_USDT.json -> BTC/USDT)
          symbol_ccxt = file
            .replace("state_", "")
            .replace(".json", "")
            .replace("_", "/");
          if (!symbol_ccxt) continue;

          const data = await fs.readFile(`${STATE_DIR}/${file}`, "utf8");
          state = JSON.parse(data);

          // 1. Збираємо статистику (V32)
          if (state.stats) {
            if (state.stats.totalPnL) {
              collectedPnl = collectedPnl.plus(
                new Decimal(state.stats.totalPnL.toString())
              );
            }
            collectedWins += state.stats.wins || 0;
            collectedLosses += state.stats.losses || 0;
          }

          // 2. ❗️ V34: ПЕРЕВІРКА "ЗОМБІ" НА ЕТАПІ ЗАВАНТАЖЕННЯ
          if (
            state.currentPosition &&
            state.currentPosition.status === "open"
          ) {
            logWarn(
              "[МЕНЕДЖЕР]",
              `[V34 Load] Знайдено активну "зомбі" позицію: ${symbol_ccxt}. Створюємо бота...`
            );

            const wsSymbol = symbol_ccxt.replace("/", "").toLowerCase();
            const bot = new StrategyBot(
              symbol_ccxt,
              wsSymbol,
              balancePerSlot,
              this
            );

            // Завантажуємо стан (це викличе V31 `registerRestoredTrade`)
            await bot.loadState(balancePerSlot);

            this.bots.set(symbol_ccxt, bot);

            // Запускаємо бота НЕГАЙНО, не чекаючи сканера
            bot.start().catch((e) => {
              logError(
                "[МЕНЕДЖЕР]",
                `[V34 Load] Помилка запуску "зомбі" бота ${symbol_ccxt}: ${e.message}`
              );
            });
          }
        } catch (e) {
          logError(
            "[МЕНЕДЖЕР]",
            `Помилка читання або парсингу файлу ${file}: ${e.message}`
          );
          if (symbol_ccxt) {
            try {
              logError(
                "[МЕНЕДЖЕР]",
                `Спроба перейменувати пошкоджений файл: ${file} -> ${file}.corrupt`
              );
              await fs.rename(
                `${STATE_DIR}/${file}`,
                `${STATE_DIR}/${file}.corrupt`
              );
            } catch (renameErr) {
              logError(
                "[МЕНЕДЖЕР]",
                `Не вдалося перейменувати пошкоджений файл: ${renameErr.message}`
              );
            }
          }
        }
      }
    }

    this.globalPnl = collectedPnl;
    this.totalWins = collectedWins;
    this.totalLosses = collectedLosses;
    logInfo(
      "[МЕНЕДЖЕР]",
      `💰 Зібраний PnL з попередніх сесій: ${this.globalPnl.toFixed(2)} USD`
    );
    logInfo(
      "[МЕНЕДЖЕР]",
      `📊 Зібрана статистика з сесій: ${this.totalWins}W / ${this.totalLosses}L`
    );
    logInfo(
      "[МЕНЕДЖЕР]",
      `📊 Лічильник угод V31 після завантаження "зомбі": ${this.openTrades.size}/${MAX_CONCURRENT_TRADES}`
    );
  }

  // ❗️ V34: Старий `loadGlobalPnlFromState` ВИДАЛЕНО, оскільки його логіка тепер у `loadAllStatesAndBots`

  getMarkets() {
    return this.markets;
  }

  async fetchTicker(symbol) {
    return withRetry(
      () => binance.fetchTicker(symbol),
      MAX_RETRY_ATTEMPTS,
      `Manager-fetchTicker-${symbol}`
    );
  }

  canOpenNewTrade() {
    return this.openTrades.size < MAX_CONCURRENT_TRADES;
  }

  registerRestoredTrade(symbol) {
    if (this.openTrades.has(symbol)) return; // V31 Захист від подвійної реєстрації
    this.openTrades.add(symbol);
    logWarn(
      "[МЕНЕДЖЕР]",
      `📈 Відновлено/Зареєстровано угоду [${symbol}]. Всього угод: ${this.openTrades.size}/${MAX_CONCURRENT_TRADES}`
    );
  }

  registerNewTrade(symbol) {
    if (this.openTrades.size >= MAX_CONCURRENT_TRADES) return false;
    this.openTrades.add(symbol);
    this.registerTrade(symbol);
    return true;
  }

  deregisterTrade(symbol) {
    this.openTrades.delete(symbol);
  }

  // ❗️ V34: Цей метод тепер запускається ПІСЛЯ `loadAllStatesAndBots`
  async refreshBotPool() {
    logInfo("[МЕНЕДЖЕР]", "=================================================");
    logInfo(
      "[МЕНЕДЖЕР]",
      `[${getLocalTimestamp(this.getTimestamp())}] 🔄 Оновлення пулу ботів...`
    );

    await this.syncTime();

    let hotPairs;
    try {
      hotPairs = await getActivePairs();
    } catch (e) {
      logError("[МЕНЕДЖЕР]", `Помилка сканера V3: ${e.message}`);
      return;
    }

    // ❗️ V34: `currentSymbols` тепер включає "зомбі", завантажених на старті
    const currentSymbols = new Set(this.bots.keys());
    const hotSymbols = new Set(hotPairs.map((p) => p.symbol_ccxt));

    // ❗️ V34: Цей цикл тепер коректно обробить "зомбі",
    // оскільки "DASH" ВЖЕ буде в currentSymbols
    for (const symbol of currentSymbols) {
      if (!hotSymbols.has(symbol)) {
        const bot = this.bots.get(symbol);
        if (bot && bot.currentPosition.status === "open") {
          logWarn(
            "[МЕНЕДЖЕР]",
            `Пара ${symbol} "охолола", але має відкриту угоду. 🛡️ Залишаємо активною (Zombie Guard).`
          );

          // ❗️ V33 FIX (залишаємо для безпеки, хоча V31 вже мав спрацювати)
          this.registerRestoredTrade(symbol);
        } else {
          logInfo(
            "[МЕНЕДЖЕР]",
            `Пара ${symbol} "охолола". Ініціюємо зупинку...`
          );
          bot?.shutdown();
        }
      }
    }

    const balancePerSlot = GLOBAL_BALANCE / MAX_CONCURRENT_TRADES;

    for (const pair of hotPairs) {
      // ❗️ V34: Створюємо бота, ТІЛЬКИ якщо він ще не існує
      if (!this.bots.has(pair.symbol_ccxt)) {
        logInfo(
          "[МЕНЕДЖЕР]",
          `Знайдено нову "гарячу" пару: ${pair.symbol_ccxt}. Запускаємо моніторинг...`
        );

        try {
          const wsSymbol = pair.symbol_ccxt.replace("/", "").toLowerCase();
          const bot = new StrategyBot(
            pair.symbol_ccxt,
            wsSymbol,
            balancePerSlot,
            this
          );
          await bot.loadState(balancePerSlot); // V31: Це викличе registerRestoredTrade, якщо треба
          this.bots.set(pair.symbol_ccxt, bot);

          bot.start().catch((e) => {
            logError(
              "[МЕНЕДЖЕР]",
              `Помилка запуску бота ${pair.symbol_ccxt}: ${e.message}`
            );
          });
        } catch (e) {
          logError(
            "[МЕНЕДЖЕР]",
            `Помилка ЗАВАНТАЖЕННЯ СТАНУ ${pair.symbol_ccxt}: ${e.message}`
          );
        }
      }
    }

    managerQueue.add(() => this.updateWebSocketConnection());

    logInfo(
      "[МЕНЕДЖЕР]",
      `Оновлення завершено. Активних ботів (моніторинг): ${this.bots.size}`
    );
    this.printReport(); // ❗️ V34: Цей звіт тепер буде коректним з першого запуску
  }

  triggerWSSUpdate() {
    managerQueue.add(() => this.updateWebSocketConnection());
  }

  async updateWebSocketConnection() {
    const requiredStreams = new Set();
    this.bots.forEach((bot) => {
      bot.getRequiredStreams().forEach((stream) => {
        requiredStreams.add(stream);
      });
    });

    const areStreamsIdentical = (a, b) => {
      if (a.size !== b.size) return false;
      for (const item of a) {
        if (!b.has(item)) return false;
      }
      return true;
    };

    if (areStreamsIdentical(this.currentStreams, requiredStreams)) {
      return;
    }

    logInfo("[МЕНЕДЖЕР]", `🔄 Оновлення WS-з'єднання...`);
    logInfo("[МЕНЕДЖЕР]", `   Кількість стрімів: ${requiredStreams.size}`);

    if (this.ws) {
      logWarn("[МЕНЕДЖЕР]", "Терміную поточне WS-з'єднання...");
      this.ws.removeAllListeners();
      this.ws.terminate();
      this.ws = null;
    }

    this.currentStreams = requiredStreams;

    if (this.currentStreams.size > 0) {
      await this.connectWSS([...this.currentStreams]);
    } else {
      logInfo("[МЕНЕДЖЕР]", "Немає активних ботів, WS зупинено.");
    }
  }

  connectWSS(streams) {
    return new Promise((resolve) => {
      if (streams.length === 0) return resolve();

      const url = `${WS_FUTURES_URL}?streams=${streams.join("/")}`;
      logInfo("[МЕНЕДЖЕР]", `📡 Підключення до ${streams.length} стрімів...`);

      this.wsReconnectAttempts = 0;
      this.ws = new WebSocket(url);

      this.ws.on("open", () => {
        logInfo("[МЕНЕДЖЕР]", "📡 Головне WS-з'єднання ВІДКРИТО.");
        this.jsonParseErrors = 0;
        this.wsReconnectAttempts = 0;
        resolve();
      });

      this.ws.on("message", this.onMultiplexMessage.bind(this));

      const reconnectHandler = () => {
        logWarn("[МЕНЕДЖЕР]", "📡 Головне WS-з'єднання ЗАКРИТО.");
        this.ws = null;
        this.reconnect();
      };

      this.ws.on("close", reconnectHandler);

      this.ws.on("error", (err) => {
        logError(
          "[МЕНЕДЖЕР]",
          `📡 Головне WS-з'єднання ПОМИЛКА: ${err.message}`
        );
        this.ws?.close();
      });

      setTimeout(() => {
        if (this.ws?.readyState !== WebSocket.OPEN) {
          logError(
            "[МЕНЕДЖЕР]",
            "Таймаут WSS підключення. Запускаю reconnect."
          );
          this.ws?.terminate();
        }
      }, 10000);
    });
  }

  reconnect() {
    if (this.wsReconnectTimer) {
      clearTimeout(this.wsReconnectTimer);
    }
    this.wsReconnectAttempts++;

    const delay = Math.min(
      1000 + 5000 * Math.pow(2, this.wsReconnectAttempts - 1),
      60000
    );
    logWarn(
      "[МЕНЕДЖЕР]",
      `[WS]: Перепідключення (спроба #${this.wsReconnectAttempts}) через ${
        delay / 1000
      }с...`
    );

    this.wsReconnectTimer = setTimeout(() => {
      if (this.ws) return;
      if (this.currentStreams.size > 0) {
        this.connectWSS([...this.currentStreams]);
      }
    }, delay);
  }

  onMultiplexMessage(data) {
    try {
      const parsed = JSON.parse(data.toString());

      if (!parsed?.stream || !parsed?.data) {
        return;
      }

      const bot = this.findBotByStreamName(parsed.stream);
      if (bot) {
        bot.onWsMessage(parsed);
      }

      this.jsonParseErrors = 0;
    } catch (e) {
      logError("[МЕНЕДЖЕР]", `Помилка парсингу JSON: ${e.message}`);
      this.jsonParseErrors++;

      if (this.jsonParseErrors > 3) {
        logError(
          "[МЕНЕДЖЕР]",
          "Забагато помилок парсингу JSON. Перезапуск WS..."
        );

        if (
          this.getTimestamp() - this.lastJsonErrorAt >
          JSON_ERROR_COOLDOWN_MS
        ) {
          this.lastJsonErrorAt = this.getTimestamp();
          this.ws?.terminate();
        } else {
          logWarn("[МЕНЕДЖЕР]", "JSON error resync проігноровано (cooldown).");
        }
      }
    }
  }

  findBotByStreamName(streamName) {
    const wsSymbol = streamName.split("@")[0];
    for (const bot of this.bots.values()) {
      if (bot.symbol_ws === wsSymbol) {
        return bot;
      }
    }
    return null;
  }

  removeBot(symbol) {
    this.bots.delete(symbol);
    this.deregisterTrade(symbol);
    logInfo(
      "[МЕНЕДЖЕР]",
      `Бот ${symbol} видалений. (Залишилось ботів: ${this.bots.size})`
    );

    this.triggerWSSUpdate();
  }

  registerTrade(symbol) {
    logInfo(
      "[МЕНЕДЖЕР]",
      `📈 Угоду зареєстровано [${symbol}]. Всього угод: ${this.openTrades.size}/${MAX_CONCURRENT_TRADES}`
    );
  }

  registerTradeClose(pnlDec) {
    this.globalPnl = this.globalPnl.plus(pnlDec);

    if (pnlDec.isPositive()) {
      this.totalWins++;
    } else {
      this.totalLosses++;
    }

    logInfo(
      "[МЕНЕДЖЕР]",
      `📉 Угоду закрито. Всього угод: ${this.openTrades.size}/${MAX_CONCURRENT_TRADES}`
    );
    this.printReport();
  }

  // V32: Більше не використовується, але залишаємо
  updateGlobalBalance(pnl) {
    this.globalPnl = this.globalPnl.plus(new Decimal(pnl));
  }

  printReport() {
    const totalTrades = this.totalWins + this.totalLosses;
    const winrate = totalTrades > 0 ? (this.totalWins / totalTrades) * 100 : 0;

    const currentGlobalBalance = new Decimal(GLOBAL_BALANCE).plus(
      this.globalPnl
    );

    logInfo(
      "[МЕНЕДЖЕР]",
      `📈 ЗВІТ: ${this.totalWins}W / ${
        this.totalLosses
      }L | Winrate: ${winrate.toFixed(2)}% | Net PnL: ${this.globalPnl.toFixed(
        4
      )} USD`
    );
    logInfo(
      "[МЕНЕДЖЕР]",
      `💰 Глобальний Баланс: ${currentGlobalBalance.toFixed(2)} USD`
    );
  }

  async shutdownManager() {
    logInfo(
      "[МЕНЕДЖЕР]",
      "🛑 Отримано сигнал SIGINT/SIGTERM. Завершення роботи..."
    );
    const botsToStop = Array.from(this.bots.values());

    if (botsToStop.length === 0) {
      logInfo("[МЕНЕДЖЕР]", "Немає активних ботів. Вихід.");
      process.exit(0);
    }

    logInfo("[МЕНЕДЖЕР]", `Зупиняємо ${botsToStop.length} ботів...`);
    const shutdownPromises = botsToStop.map((bot) => bot.shutdown());

    await Promise.all(shutdownPromises);

    logInfo("[МЕНЕДЖЕР]", "Всі боти зупинено. Вихід.");
    process.exit(0);
  }
}

// ========== ЗАПУСК (V34) ==========
const manager = new BotManager();

const gracefulShutdown = () => {
  process.removeAllListeners("SIGINT");
  process.removeAllListeners("SIGTERM");
  manager.shutdownManager();
};

process.on("SIGINT", gracefulShutdown); // Ctrl+C
process.on("SIGTERM", gracefulShutdown); // Docker stop

manager.initialize();
