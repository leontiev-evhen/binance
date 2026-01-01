import fs from "fs/promises";
import path from "path";
import ccxt from "ccxt"; // Потрібен для отримання актуальних цін

const LEDGER_FILE = path.resolve("./paper_positions_v64.json");
const START_BALANCE = 100;

// Ініціалізація біржі (тільки публічний API, ключі не потрібні)
const exchange = new ccxt.binance({
  enableRateLimit: true,
  options: { defaultType: "future" },
});

async function showDashboard() {
  try {
    const raw = await fs.readFile(LEDGER_FILE, "utf8");
    const ledger = JSON.parse(raw);

    const freeBalance = ledger.meta.balance;
    let lockedMargin = 0;
    let totalUnrealizedPnL = 0;
    const positionsData = [];

    // 1. Отримуємо список активних символів
    const activeSymbols = Object.keys(ledger.positions);
    let tickers = {};

    // 2. Завантажуємо актуальні ціни з біржі (якщо є позиції)
    if (activeSymbols.length > 0) {
      try {
        // Очищаємо символи від суфікса :USDT для запиту (наприклад MERL/USDT:USDT -> MERL/USDT)
        const cleanSymbols = activeSymbols.map((s) => s.split(":")[0]);
        tickers = await exchange.fetchTickers(cleanSymbols);
      } catch (e) {
        console.log(e);

        // Якщо помилка мережі, просто ігноруємо ціни
      }
    }

    // 3. Обробка позицій
    for (const [symbol, pos] of Object.entries(ledger.positions)) {
      lockedMargin += pos.marginLocked;

      // Отримуємо ціну
      const currentPrice = tickers[symbol]?.last;

      let pnl = 0;
      let pnlPercent = 0;

      // Розрахунок PnL, якщо є ціна
      if (currentPrice) {
        if (pos.side === "long") {
          pnl = (currentPrice - pos.entryPrice) * pos.qty;
        } else {
          pnl = (pos.entryPrice - currentPrice) * pos.qty;
        }
        // Відсоток PnL відносно маржі (ROE)
        pnlPercent = (pnl / pos.marginLocked) * 100;
      }

      totalUnrealizedPnL += pnl;

      // Форматування для таблиці
      const pnlStr =
        pnl >= 0 ? `🟢 +$${pnl.toFixed(2)}` : `🔴 $${pnl.toFixed(2)}`;

      const roeStr =
        pnlPercent >= 0
          ? `+${pnlPercent.toFixed(1)}%`
          : `${pnlPercent.toFixed(1)}%`;

      positionsData.push({
        Symbol: symbol,
        Side: pos.side.toUpperCase(),
        EntryTime: new Date(pos.startTime).toLocaleTimeString(),
        Entry: pos.entryPrice.toFixed(4),
        Current: currentPrice ? currentPrice.toFixed(4) : "---",
        Margin: `$${pos.marginLocked.toFixed(2)}`,
        "uPnL ($)": pnlStr,
        "ROE (%)": roeStr,
        BE: pos.isBreakevenActive ? "🛡️ YES" : "NO", // Показуємо статус Breakeven
      });
    }

    // 4. Фінальні розрахунки
    const walletBalance = freeBalance + lockedMargin; // Баланс гаманця
    const trueEquity = walletBalance + totalUnrealizedPnL; // Реальний капітал з врахуванням відкритих угод
    const totalProfit = trueEquity - START_BALANCE;
    const totalProfitPercent = (totalProfit / START_BALANCE) * 100;

    const tradeWins =
      ledger.history.filter(
        (t) => t.reason === "TP" || (t.reason === "TIMEOUT" && t.pnl > 0)
      )?.length || 0;
    const tradeLosses =
      ledger.history.filter(
        (t) =>
          (t.reason === "SL" && t.pnl < 0) ||
          (t.reason === "TIMEOUT" && t.pnl < 0)
      )?.length || 0;
    const tradeBreakeven =
      ledger.history.filter(
        (t) =>
          (t.reason === "SL" || t.reason === "SL (Profit Protect)") && t.pnl > 0
      )?.length || 0;

    // 5. Вивід
    console.clear();
    console.log("========================================");
    console.log(`🚀 V64 FORTRESS INTELLIGENT DASHBOARD`);
    console.log("========================================");
    console.log(`💰 Start Balance:    $${START_BALANCE.toFixed(2)}`);
    console.log(
      `💼 Wallet Balance:   $${walletBalance.toFixed(2)} (Cash + Margin)`
    );
    console.log(
      `💵 True Equity:      $${trueEquity.toFixed(2)} ${
        trueEquity > START_BALANCE ? "🚀" : "🔻"
      }`
    );
    console.log("----------------------------------------");
    console.log(
      `📊 Total PnL:        ${
        totalProfit >= 0 ? "🟢" : "🔴"
      } $${totalProfit.toFixed(2)} (${totalProfitPercent.toFixed(2)}%)`
    );
    console.log(
      `🌊 Floating PnL:     ${
        totalUnrealizedPnL >= 0 ? "🟢" : "🔴"
      } $${totalUnrealizedPnL.toFixed(2)}`
    );
    console.log("========================================");
    console.log("🔓 OPEN POSITIONS:");
    if (positionsData.length === 0)
      console.log("  (No open positions - Scanner working...)");
    else console.table(positionsData);
    console.log("========================================");
    console.log(`📜 HISTORY: ${ledger.history.length} Trades`);
    console.log(
      `✅ Wins: ${tradeWins} | ❌ Losses: ${tradeLosses} | 🏆 Winrate: ${
        tradeWins + tradeLosses > 0
          ? ((tradeWins / (tradeWins + tradeLosses)) * 100).toFixed(2)
          : "0"
      }% | 🛡️ Breakeven: ${tradeBreakeven}`
    );
    console.log("========================================");
    console.log(`🕒 Last Update: ${new Date().toLocaleTimeString()}`);
  } catch (e) {
    console.log("Waiting for data...", e.message);
  }
}

// Запускаємо один раз або в циклі
showDashboard();
