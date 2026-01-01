// scanner_v3_diversified.js
// 🏆🏆🏆 V3.0.0 (Diversified Scoring) 🏆🏆🏆

import ccxt from "ccxt";
import { BLACKLIST } from "./blacklist.js"; // V3: Винесено
import { getSector } from "./sector_map.js"; // V3: Новий модуль

// ========== CONFIGURATION & RESILIENCE HELPERS ==========
const MAX_RETRY_ATTEMPTS = 3;
const EXCHANGE_ID = "binance";
const BINANCE_FUTURES_URL = "https://fapi.binance.com";

// 2. Фільтри Ризиків та Ліквідності
const MIN_DAYS_LISTED = 90;
const MIN_24H_VOLUME_USD = 100 * 1000 * 1000;
const MAX_VOLATILITY_PCT = 150.0;

// 4. Налаштування Скорингу (V3.0)
// ❗️ V3 (П.1): Зміна ваги. Знижуємо пріоритет "хаосу".
const WEIGHT_VOLUME = 0.6; // (було 0.45)
const WEIGHT_CHANGE = 0.4; // (було 0.55)
const MAX_PAIRS_TO_RETURN = 20;

// ❗️ V3 (П.3): Фільтр Диверсифікації
const MAX_PER_SECTOR = 2;

// HELPER: Sleep function
const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

// HELPER: Retry для Scanner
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
          `[RETRY SCANNER] ⚠️ ${context} Помилка: ${e.message}. Повтор через ${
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

// ========== EXCHANGE INITIALIZATION ==========
const binance = new ccxt.binance({
  id: EXCHANGE_ID,
  enableRateLimit: true,
  options: {
    defaultType: "future",
    urls: { api: { fapi: BINANCE_FUTURES_URL } },
  },
});

// ========== CORE SCANNER LOGIC ==========

/**
 * Розраховує скоринг (V3 - Змінені ваги).
 */
function calculateScore(volume, change) {
  return volume * WEIGHT_VOLUME + change * WEIGHT_CHANGE;
}

/**
 * Отримує "гарячі" пари (V3 - Диверсифіковані).
 */
export async function getActivePairs() {
  console.log("[Сканер] 🔄 Оновлення 'гарячих' пар (V3.0.0 - Diversified)...");

  let allTickers;
  let exchangeMarkets;
  try {
    exchangeMarkets = await withRetry(
      () => binance.loadMarkets(true),
      MAX_RETRY_ATTEMPTS,
      "loadMarkets"
    );
    allTickers = await withRetry(
      () => binance.fetchTickers(),
      MAX_RETRY_ATTEMPTS,
      "fetchTickers"
    );
  } catch (e) {
    console.error(
      `[Сканер] ❌ Фатальна Помилка API: Не вдалося отримати ринки/тікери після ${MAX_RETRY_ATTEMPTS} спроб: ${e.message}`
    );
    return [];
  }

  const availableSymbols = Object.keys(allTickers).filter((s) =>
    s.endsWith("USDT")
  );

  const scores = [];
  let volumeFilteredCount = 0;
  let changeFilteredCount = 0;
  let historyFilteredCount = 0;
  let limitsFilteredCount = 0;
  let blacklistFilteredCount = 0;
  let initialTickersCount = availableSymbols.length;

  const volumes = [];
  const absoluteChanges = [];

  for (const symbol of availableSymbols) {
    const market = exchangeMarkets[symbol];
    const ticker = allTickers[symbol];

    const normalizedSymbol = symbol.replace("/", "").replace(":USDT", "");

    if (BLACKLIST.has(normalizedSymbol)) {
      blacklistFilteredCount++;
      continue;
    }

    if (!market || !market.limits || !market.limits.amount) {
      limitsFilteredCount++;
      continue;
    }

    const info = ticker.info;
    const volume = parseFloat(info.quoteVolume);
    const change24h = parseFloat(info.priceChangePercent);

    if (
      !isFinite(volume) ||
      !isFinite(change24h) ||
      volume < MIN_24H_VOLUME_USD
    ) {
      volumeFilteredCount++;
      continue;
    }

    if (Math.abs(change24h) > MAX_VOLATILITY_PCT) {
      changeFilteredCount++;
      continue;
    }

    if (market.info && market.info.onboardDate) {
      const onboardTime = parseInt(market.info.onboardDate);
      if (Date.now() - onboardTime < MIN_DAYS_LISTED * 24 * 60 * 60 * 1000) {
        historyFilteredCount++;
        continue;
      }
    }

    volumes.push(volume);
    absoluteChanges.push(Math.abs(change24h));

    scores.push({
      symbol_ccxt: symbol.replace(":USDT", ""),
      symbol_ws: symbol.replace("/", "").replace(":USDT", "").toLowerCase(),
      volume: volume,
      change: change24h,
      abs_change: Math.abs(change24h),
      score: 0,
    });
  }

  // ========== NORMALIZATION AND SCORING ==========

  const maxVolume = volumes.length > 0 ? Math.max(...volumes) : 1;
  const maxChange =
    absoluteChanges.length > 0 ? Math.max(...absoluteChanges) : 1;

  console.log(
    `[Сканер] 📊 Max Values: Volume=${maxVolume.toFixed(
      2
    )}, Change=${maxChange.toFixed(2)}`
  );
  console.log(
    `[Сканер] ℹ️ Пройшло фільтри: ${scores.length} пар (із ${initialTickersCount} доступних).`
  );

  if (scores.length === 0) {
    console.warn(
      "[Сканер] ⚠️ Жодна пара не підходить під критерії. Повертаємо 0 пар."
    );
    return [];
  }
  if (maxVolume === 0 || maxChange === 0) {
    console.warn(
      "[Сканер] ⚠️ Неможливо розрахувати скоринг через нульові максимальні обсяги/зміни."
    );
    return [];
  }

  for (const pair of scores) {
    const normalizedVolume = pair.volume / maxVolume;
    const normalizedChange = pair.abs_change / maxChange;
    pair.score = calculateScore(normalizedVolume, normalizedChange);
  }

  // Спочатку сортуємо ВСІ пари за балами
  const sortedByScore = scores.sort((a, b) => {
    if (b.score !== a.score) {
      return b.score - a.score;
    }
    return b.volume - a.volume;
  });

  // ❗️ V3 (П.4): Логування насичення *до* диверсифікації
  console.log(
    `[Сканер] 📊 Score Saturation Check (Top 10): ${sortedByScore
      .slice(0, 10)
      .map((p) => p.score.toFixed(3))
      .join(", ")}`
  );

  // ❗️ V3 (П.3): Фільтр Диверсифікації
  const hotPairs = [];
  const usedSectors = new Map();

  for (const pair of sortedByScore) {
    const sector = getSector(pair.symbol_ccxt);
    const sectorCount = usedSectors.get(sector) || 0;

    // Додаємо пару, тільки якщо ліміт по сектору не вичерпано
    if (sectorCount < MAX_PER_SECTOR) {
      hotPairs.push(pair);
      usedSectors.set(sector, sectorCount + 1);
    }

    // Зупиняємось, коли набрали 20 диверсифікованих пар
    if (hotPairs.length >= MAX_PAIRS_TO_RETURN) {
      break;
    }
  }

  // ========== LOGGING ==========
  console.log(
    `[Сканер] ✅ Знайдено ${hotPairs.length} диверсифікованих "гарячих" пар (V3.0.0 - Рейтинг).`
  );
  console.log(
    `[Сканер]    (Відфільтровано: ${volumeFilteredCount} < $${
      MIN_24H_VOLUME_USD / 1000000
    }M, ${historyFilteredCount} < ${MIN_DAYS_LISTED}д, ${limitsFilteredCount} формату/лімітів, ${changeFilteredCount} > ${MAX_VOLATILITY_PCT}%, ${blacklistFilteredCount} з чорного списку)`
  );

  hotPairs.forEach((p, index) => {
    console.log(
      `[Сканер]    ${index + 1}. ${p.symbol_ccxt}    Score: ${p.score.toFixed(
        4
      )} (Vol: ${(p.volume / 1000000).toFixed(2)}M, Chg: ${p.change.toFixed(
        2
      )}%) [${getSector(p.symbol_ccxt)}]`
    );
  });

  return hotPairs;
}
