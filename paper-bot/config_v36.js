// config.js
export const TRADE_SETTINGS = {
  OHLCV_MONITOR_TIMEFRAME: "15m",
  PAPER_TRADE_MODE: "future",
  PAPER_TRADE_START_BALANCE: 100,
  LEVERAGE: 5,

  // Limit Positions
  MAX_OPEN_POSITIONS: 5,

  // Timings
  COOLDOWN_AFTER_LOSSES: 45 * 60 * 1000, // 45 хвилин відпочинку після угоди
  COOLDOWN_AFTER_WINS: 5 * 60 * 1000, // 5 хвилин відпочинку після виграшу

  COOLDOWN_ON_ERROR_MS: 10000,

  // Data Freshness
  STALE_TICKER_TOLERANCE_MS: 15000, // Трохи збільшили для 5m
  STALE_OB_TOLERANCE_MS: 15000,

  MIN_TRADE_LIFETIME_MS: 10000,
  MAX_TRADE_DURATION_MS: 4 * 60 * 60 * 1000, // 4 години
};

export const STRATEGY_CONSTANTS = {
  TF_ENTRY: "15m", // Синхронізовано з моніторингом

  // Параметри індикаторів
  ATR_PERIOD: 14,
  RSI_PERIOD: 14,

  // Налаштування для пошуку Дивергенції
  DIV_LOOKBACK_CANDLES: 30, // Шукаємо піки в межах 30 свічок
  RSI_LOW_THRESHOLD: 40, // Шукаємо Bullish Div тільки якщо RSI < 40
  RSI_HIGH_THRESHOLD: 60, // Шукаємо Bearish Div тільки якщо RSI > 60

  WARMUP_CANDLE_COUNT: 300,
  ADX_MAX_THRESHOLD: 32, // Нове: Максимальний ADX для входу при дивергенції

  // Ризик
  RISK_PER_TRADE: 0.015, // 1.5% на угоду
  MAX_MARGIN_PER_TRADE_PERCENT: 0.15, // Макс 15% депо на монету

  SL_ATR_MULT: 1.5,
  TP_ATR_MULT: 2.2,
  MIN_RR_RATIO: 1.3,
};

export const TIMING_SETTINGS = {
  POLL_INTERVAL_MS: 5000,
  API_CONCURRENCY_LIMIT: 10,
};

export const SYMBOLS_TO_TRADE = [
  "SUI/USDT",
  "OP/USDT",
  "FIL/USDT",
  "UNI/USDT",
  "MATIC/USDT",
  "LINK/USDT",
  "APT/USDT",
  "ARB/USDT",
  "DOGE/USDT",
  "ADA/USDT",
  "XRP/USDT",
  "SOL/USDT",
  "AVAX/USDT",
  "AAVE/USDT",
];

export const LOG_LEVEL = 2;

export const SCANNER_SETTINGS = {
  MIN_QUOTE_VOLUME: 30_000_000, // $30M
  MIN_DAYS_LISTED: 60,
  MAX_SPREAD: 0.002, // 0.2%
  MAX_MARKDEV: 0.01, // 1% mark price deviation allowed
  WICKINESS_THRESHOLD: 0.25, // if 24h range / last > 18% -> too "wicky"
  TOP_N: 20,
  WEIGHT_VOL: 0.6,
  WEIGHT_CHG: 0.3,
};
