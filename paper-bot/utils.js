// utils.js

import Decimal from "decimal.js";
import { LOG_LEVEL, MAX_RETRY_ATTEMPTS } from "./config.js";

// ========== LOGGING ==========
const LOG_LEVELS = { debug: 1, info: 2, warn: 3, error: 4 };
const CURRENT_LOG_LEVEL = LOG_LEVELS[LOG_LEVEL] || 2;

export const logDebug = (prefix, ...args) => {
  if (CURRENT_LOG_LEVEL <= LOG_LEVELS.debug)
    console.log(`[DEBUG] ${prefix}`, ...args);
};
export const logInfo = (prefix, ...args) => {
  if (CURRENT_LOG_LEVEL <= LOG_LEVELS.info) console.log(`${prefix}`, ...args);
};
export const logWarn = (prefix, ...args) => {
  if (CURRENT_LOG_LEVEL <= LOG_LEVELS.warn)
    console.warn(`[WARN] ⚠️ ${prefix}`, ...args);
};
export const logError = (prefix, ...args) => {
  if (CURRENT_LOG_LEVEL <= LOG_LEVELS.error)
    console.error(`[ERROR] ❌ ${prefix}`, ...args);
};

// ========== ASYNC HELPERS ==========
export const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

export async function withRetry(
  fn,
  attempts = MAX_RETRY_ATTEMPTS,
  context = ""
) {
  for (let i = 0; i < attempts; i++) {
    try {
      return await fn();
    } catch (e) {
      if (
        i < attempts - 1 &&
        /429|timeout|ECONN|ETIMEDOUT|fetch failed/i.test(e.message)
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
      logError(
        `[RETRY] ❌ ${context} Провал після ${i + 1} спроб: ${e.message}`
      );
      throw e;
    }
  }
}

// ========== DECIMAL & PRECISION HELPERS (V17/V19) ==========
export function floorToStep(qty, step) {
  if (!isFinite(step) || step <= 0) return qty;

  try {
    const qtyDec = new Decimal(qty);
    const stepDec = new Decimal(step);
    const flooredQty = qtyDec.div(stepDec).floor().times(stepDec);
    return flooredQty.toFixed();
  } catch (e) {
    logError(
      "[floorToStep]",
      `Помилка Decimal.js: ${e.message}. Qty=${qty}, Step=${step}`
    );
    const decimals = step.toString().split(".")[1]?.length || 0;
    const flooredQty = Math.floor(qty / step) * step;
    return parseFloat(flooredQty.toFixed(decimals));
  }
}

// ========== TIME HELPERS ==========
export const getLocalTimestamp = (dateInput = new Date()) => {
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
