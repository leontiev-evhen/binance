import WebSocket from "ws";
import { Telegraf } from "telegraf";
import axios from "axios";

const BINANCE_WS = "wss://fstream.binance.com/ws";
const TELEGRAM_BOT_TOKEN = "";
const TELEGRAM_CHAT_ID = "";

const bot = new Telegraf(TELEGRAM_BOT_TOKEN);

// Thresholds
const PRICE_ALERT_THRESHOLD_PERCENT = 0.6;
const VOLUME_ALERT_THRESHOLD_PERCENT = 5;
const OPEN_INTEREST_ALERT_THRESHOLD = 5;

// Cooldown period in seconds
const COOLDOWN_PERIOD = 300; // 5 minutes
const COOLDOWN_PERIOD_OI_REQUEST = 10; // 10 seconds for open interest requests

let reconnectAttempts = 0;
const MAX_RECONNECT_ATTEMPTS = 10; // Maximum reconnection attempts
const RECONNECT_INTERVAL_BASE = 1000; // Initial delay (1 second)

// Data tracking for symbols
const symbolsData = {};

// Function to calculate a simple moving average
const calculateAverage = (data) =>
  data.reduce((sum, val) => sum + val, 0) / data.length;

function handleTickers(tickers) {
  if (Array.isArray(tickers)) {
    tickers.forEach(async (ticker) => {
      const symbol = ticker.s;
      const currentPrice = parseFloat(ticker.c);
      const currentVolume = parseFloat(ticker.q);

      if (!symbol.endsWith("USDT")) return;

      // Initialize data for the symbol
      if (!symbolsData[symbol]) {
        symbolsData[symbol] = {
          prices: [],
          volumes: [],
          signalsCount: 0,
          lastSignalTime: null,
        };
      }

      const symbolEntry = symbolsData[symbol];
      const { prices, volumes } = symbolEntry;

      // Add current data and limit the size to 100 ticks
      prices.push(currentPrice);
      volumes.push(currentVolume);
      if (prices.length > 200) prices.shift();
      if (volumes.length > 200) volumes.shift();

      // Calculate averages and percentage changes
      const averagePrice = calculateAverage(prices);
      const averageVolume = calculateAverage(volumes);
      const priceChangePercent =
        ((currentPrice - averagePrice) / averagePrice) * 100;
      const volumeChangePercent =
        ((currentVolume - averageVolume) / averageVolume) * 100;

      // Check if thresholds are met
      if (
        Math.abs(priceChangePercent) >= PRICE_ALERT_THRESHOLD_PERCENT ||
        Math.abs(volumeChangePercent) >= VOLUME_ALERT_THRESHOLD_PERCENT
      ) {
        const now = Date.now();

        // Skip fetching open interest if within cooldown
        if (
          symbolEntry.lastOIRequestTime &&
          (now - symbolEntry.lastOIRequestTime) / 1000 <
            COOLDOWN_PERIOD_OI_REQUEST
        ) {
          console.log(
            `Cooldown active for OI request of ${symbol}, skipping OI fetch.`
          );
          return;
        }

        symbolEntry.lastOIRequestTime = now;

        const oiChangePercent = await fetchOpenInterestChange(symbol);
        console.log(
          `Open Interest Change: ${oiChangePercent} - ${symbol} Price:${priceChangePercent} Volume:${volumeChangePercent} at ${new Date().toLocaleString()}`
        );

        if (
          oiChangePercent !== null &&
          Math.abs(oiChangePercent) >= OPEN_INTEREST_ALERT_THRESHOLD
        ) {
          const now = Date.now();
          if (
            !symbolEntry.lastSignalTime ||
            (now - symbolEntry.lastSignalTime) / 1000 > COOLDOWN_PERIOD
          ) {
            // Update last alert time
            symbolEntry.lastSignalTime = now;
            symbolEntry.signalsCount++;
            const direction = oiChangePercent > 0 ? "increased" : "decreased";
            sendTelegramMessage(
              `⚡️ Alert for ${symbol}\n` +
                `[Coin Glass](https://www.coinglass.com/tv/Binance_${symbol})\n` +
                `[TradingView](https://www.tradingview.com/chart/xifKbsb6/?symbol=BINANCE%3A${symbol})\n` +
                `＄ Current Price: ${currentPrice}\n` +
                `📈 Price Change: ${priceChangePercent.toFixed(2)}%\n` +
                `📊 Volume Change: ${volumeChangePercent.toFixed(2)}%\n` +
                `📉 Open Interest ${direction}: ${oiChangePercent.toFixed(
                  2
                )}%\n` +
                `🔊 Signals Count: ${symbolEntry.signalsCount}\n` +
                `📅 Time: ${new Date().toLocaleString()}\n`
            );
          } else {
            console.log(`Cooldown active for ${symbol}, skipping alert.`);
          }
        }
      }
    });
  }
}

// Function to fetch open interest change
async function fetchOpenInterestChange(symbol) {
  try {
    const response = await axios.get(
      "https://fapi.binance.com/futures/data/openInterestHist",
      {
        params: { symbol, period: "5m", limit: 2 },
      }
    );
    const data = response.data;
    if (data.length >= 2) {
      const [previous, latest] = data.slice(-2);
      const previousOI = parseFloat(previous.sumOpenInterest);
      const latestOI = parseFloat(latest.sumOpenInterest);
      return ((latestOI - previousOI) / previousOI) * 100;
    }
    return null;
  } catch (error) {
    console.error(`Error fetching open interest for ${symbol}:`, error.message);
    return null;
  }
}

// Function to send a message to Telegram
function sendTelegramMessage(message) {
  bot.telegram
    .sendMessage(TELEGRAM_CHAT_ID, message, { parse_mode: "Markdown" })
    .then(() => console.log("Message sent to Telegram"))
    .catch((error) => console.error("Error sending Telegram message:", error));
}

function connectWebSocket() {
  console.log("Connecting to WebSocket...");
  const ws = new WebSocket(BINANCE_WS);

  ws.on("open", () => {
    console.log("WebSocket connected");
    reconnectAttempts = 0; // Reset reconnection attempts on successful connection
    ws.send(
      JSON.stringify({ method: "SUBSCRIBE", params: ["!ticker@arr"], id: 1 })
    );
  });

  ws.on("message", async (data) => {
    const tickers = JSON.parse(data);
    // Process tickers here...
    handleTickers(tickers);
  });

  ws.on("close", () => {
    console.log("WebSocket disconnected");
    attemptReconnect();
  });

  ws.on("error", (error) => {
    console.error("WebSocket error:", error);
    attemptReconnect();
  });
}

// Function to attempt reconnection
function attemptReconnect() {
  if (reconnectAttempts >= MAX_RECONNECT_ATTEMPTS) {
    console.error("Max reconnection attempts reached. Exiting.");
    return;
  }

  const delay = RECONNECT_INTERVAL_BASE * Math.pow(2, reconnectAttempts); // Exponential backoff
  reconnectAttempts += 1;

  console.log(`Attempting to reconnect in ${delay / 1000} seconds...`);
  setTimeout(() => {
    connectWebSocket();
  }, delay);
}

// Start the WebSocket connection
connectWebSocket();
