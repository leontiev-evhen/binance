// config.js

// ========== GLOBAL CONFIGURATION (V23) ==========
export const LOG_LEVEL = "info";

export const GLOBAL_BALANCE = 200;
export const MAX_CONCURRENT_TRADES = 3;
// V22.1: Адаптивний (2 години)
export const REFRESH_INTERVAL_MS = 1000 * 60 * 60 * 2;

// ========== API & RETRY CONFIG ==========
export const MAX_RETRY_ATTEMPTS = 3;
export const WS_FUTURES_URL = "wss://fstream.binance.com/stream";

// ========== TIMEFRAMES & HISTORY ==========
export const TF_TREND = "30m";
export const TF_ENTRY = "5m";
export const TF_TREND_MS = 30 * 60 * 1000;
export const TF_ENTRY_MS = 5 * 60 * 1000;
export const CANDLES_TO_FETCH = 250;
export const MAX_CANDLES = CANDLES_TO_FETCH;
export const WARMUP_PERIOD = 30;

// ========== RISK & POSITION MANAGEMENT ==========
export const RISK_PER_TRADE = 0.03; // 3%
export const COMMISSION_RATE = 0.0004;
export const POSITION_TIMEOUT_MS = 8 * 60 * 60 * 1000;
export const COOLDOWN_MS = 1000 * 60 * 10;
export const MAX_CONFIRMATION_MS = 5 * 5 * 60 * 1000;
export const SHUTDOWN_IO_TIMEOUT_MS = 5000;

// ========== TECHNICAL INDICATORS PARAMETERS ==========
export const ATR_PERIOD = 14;
export const ADX_PERIOD = 14;
export const STROCH_K = 14;
export const STROCH_SMOOTH = 3;
export const STROCH_D = 3;
export const STOCH_OVERBOUGHT = 80;
export const STOCH_OVERSOLD = 20;

// ========== WSS & RESYNC ==========
export const RESYNC_COOLDOWN_MS = 60 * 1000;
export const TICK_THROTTLE_MS = 200;
export const JSON_ERROR_COOLDOWN_MS = 60 * 1000;
export const MAX_RESYNC_FAILURES = 5;

// ========== DIRECTORIES ==========
export const CSV_DIR = "trades_v7_logs";
export const STATE_DIR = "state_v7_logs";
