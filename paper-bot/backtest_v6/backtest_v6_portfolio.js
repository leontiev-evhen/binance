// backtest_v6_portfolio.js
//
// 1. Запускає scanner.js, щоб отримати 20 "гарячих" пар.
// 2. Імпортує V5-логіку з `backtest_v5_logic.js`.
// 3. Запускає бектест для кожної пари ПОСЛІДОВНО.
// 4. Виводить загальний портфельний PnL.

import { getActivePairs } from "../scanner.js";
import { runSinglePairBacktest } from "./backtest_v5_logic_NoEMA.js";
import { createObjectCsvWriter } from "csv-writer";

const START_BALANCE = 1000; // Загальний баланс портфеля
const DAYS_HISTORY = 90;

async function runPortfolioBacktest() {
  console.log("=================================================");
  console.log("  Запуск ПОРТФЕЛЬНОГО Бектесту (V6)");
  console.log(`  Період: ${DAYS_HISTORY} днів. Баланс: ${START_BALANCE} USD`);
  console.log("=================================================");

  // 1. Отримати "гарячі" пари
  // Отримати "гарячі" пари
  const hotPairSymbols = [
    "BTC/USDT",
    // "ETH/USDT",
    // "BNB/USDT",
    // "XRP/USDT",
    // "LTC/USDT",
    // "SOL/USDT",
    // "AVAX/USDT",
    // "ADA/USDT",
    // "SUI/USDT",
    // "APT/USDT",
    // "MATIC/USDT",
    // "OP/USDT",
    // "ARB/USDT",
    // "DOGE/USDT",
    // "SHIB/USDT",
    // "PEPE/USDT",
    // "LINK/USDT",
    // "UNI/USDT",
    // "AAVE/USDT",
    // "FIL/USDT",
    // "ATOM/USDT",
  ];

  // Формуємо масив об'єктів з потрібними полями
  const hotPairs = hotPairSymbols.map((symbol) => ({
    symbol_ccxt: symbol,
    symbol_ws: symbol.replace("/", "").toLowerCase(),
    volume: 0,
    change: 0,
    abs_change: 0,
    score: 0,
  }));
  if (hotPairs.length === 0) {
    console.error("Не знайдено активних пар. Зупинка.");
    return;
  }
  console.log(
    `\n🔥 Знайдено ${hotPairs.length} пар. Починаємо бектест для кожної...`
  );

  const allTrades = [];
  let totalPnl = 0;
  let totalWins = 0;
  let totalLosses = 0;

  // Призначаємо рівну частину балансу на кожну пару для бектесту
  // Це спрощення, але дає нам змогу підсумувати PnL
  const balancePerPair = START_BALANCE / hotPairs.length;

  // 2. ПОСЛІДОВНИЙ бектест
  // (Робимо це в циклі for..of, щоб не заблокувати API Binance)
  for (const pair of hotPairs) {
    console.log(`\n--- [${pair.symbol_ccxt}] Початок бектесту... ---`);
    const result = await runSinglePairBacktest(
      pair.symbol_ccxt,
      balancePerPair
    );

    console.log(
      `--- [${pair.symbol_ccxt}] Результат: ${
        result.trades.length
      } угод, PnL: ${result.pnl.toFixed(
        2
      )} USD, Winrate: ${result.winrate.toFixed(2)}% ---`
    );

    allTrades.push(...result.trades);
    totalPnl += result.pnl;
    totalWins += result.wins;
    totalLosses += result.losses;
  }

  // 3. Загальні результати
  const totalTrades = totalWins + totalLosses;
  const totalWinrate = totalTrades > 0 ? (totalWins / totalTrades) * 100 : 0;
  const finalBalance = START_BALANCE + totalPnl;

  console.log("\n=================================================");
  console.log("  🏁 ЗАГАЛЬНІ РЕЗУЛЬТАТИ ПОРТФЕЛЯ (V6) 🏁");
  console.log("=================================================");
  console.log(`  Пари: ${hotPairs.length}`);
  console.log(`  Період: ${DAYS_HISTORY} днів`);
  console.log(`  Загальна к-сть угод: ${totalTrades}`);
  console.log(`  Перемоги: ${totalWins} | Поразки: ${totalLosses}`);
  console.log(`  Загальний Winrate: ${totalWinrate.toFixed(2)}%`);
  console.log(`  Початковий баланс: ${START_BALANCE.toFixed(2)} USD`);
  console.log(`  Кінцевий баланс: ${finalBalance.toFixed(2)} USD`);
  console.log(`  Загальний PnL: ${totalPnl.toFixed(2)} USD`);

  // (Опціонально) Зберегти всі угоди в один CSV
  if (allTrades.length > 0) {
    const csvWriter = createObjectCsvWriter({
      path: "backtest_v6_portfolio_results.csv",
      header: [
        { id: "symbol", title: "SYMBOL" },
        { id: "side", title: "SIDE" },
        { id: "pnlUsd", title: "PNL_USD" },
        { id: "reason", title: "REASON" },
      ],
    });
    await csvWriter.writeRecords(allTrades);
    console.log(`\nУгоди збережено у backtest_v6_portfolio_results.csv`);
  }
}

runPortfolioBacktest().catch(console.error);
