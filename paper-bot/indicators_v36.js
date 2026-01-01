// indicators_v36.js
// 🏆 V36: FORTRESS EDITION (Canonical Math Fixes)
// Fixed: RMA Initialization, ADX Smoothing, Null Safety

// ============================================================
// 1. BASIC AVERAGES (SMA, EMA, RMA)
// ============================================================

export function computeSMA(data, period) {
  if (data.length < period) return data.map(() => null);

  let sma = [];
  let sum = 0;

  // Початкове заповнення null
  for (let i = 0; i < period - 1; i++) {
    sma.push(null);
    sum += data[i];
  }
  // Додаємо останній елемент для першого SMA
  sum += data[period - 1];
  sma.push(sum / period);

  // Ковзаюче вікно
  for (let i = period; i < data.length; i++) {
    sum += data[i] - data[i - period];
    sma.push(sum / period);
  }
  return sma;
}

export function computeEMA(data, period) {
  if (data.length === 0) return [];

  const k = 2 / (period + 1);
  // Для EMA зазвичай допустимо почати з першого значення,
  // але для точності краще SMA. Тут залишимо просту версію для швидкості,
  // оскільки EMA швидко адаптується.
  const emaArray = [data[0]];

  for (let i = 1; i < data.length; i++) {
    const ema = data[i] * k + emaArray[i - 1] * (1 - k);
    emaArray.push(ema);
  }
  return emaArray;
}

// ✅ FIXED: Canonical Wilder's Smoothing (RMA)
// Перше значення має бути SMA, а не data[0]
export function computeRMA(data, period) {
  if (data.length < period) return data.map(() => null);

  const rmaArray = [];
  let sum = 0;

  // 1. Рахуємо SMA для першого значення
  for (let i = 0; i < period; i++) {
    sum += data[i];
    if (i < period - 1) rmaArray.push(null); // Заповнюємо пустоту
  }

  let val = sum / period;
  rmaArray.push(val);

  // 2. Далі використовуємо формулу Уайлдера
  const alpha = 1 / period;
  for (let i = period; i < data.length; i++) {
    val = data[i] * alpha + val * (1 - alpha);
    rmaArray.push(val);
  }

  return rmaArray;
}

// ============================================================
// 2. VOLATILITY INDICATORS (ATR, BB)
// ============================================================

// ✅ FIXED: ATR using Correct RMA
export function computeATR(high, low, close, period) {
  if (high.length < period + 1) return high.map(() => 0); // Безпечне повернення

  const tr = [0]; // Перший TR завжди 0 або High-Low
  // TR calculation
  for (let i = 1; i < high.length; i++) {
    const hl = high[i] - low[i];
    const hc = Math.abs(high[i] - close[i - 1]);
    const lc = Math.abs(low[i] - close[i - 1]);
    tr.push(Math.max(hl, hc, lc));
  }

  // Використовуємо виправлений RMA
  const atr = computeRMA(tr, period);

  // Заміна null на 0 для безпеки (якщо бот не вміє обробляти null)
  // Або краще залишити null, щоб бот знав, що даних немає.
  // У вашому коді краще null, бо є перевірка !isFinite
  return atr;
}

export function computeStdDev(data, sma, period) {
  let std = [];
  for (let i = 0; i < data.length; i++) {
    if (sma[i] === null || i < period - 1) {
      std.push(null);
      continue;
    }
    let sum = 0;
    for (let j = 0; j < period; j++) {
      const diff = data[i - j] - sma[i];
      sum += diff * diff;
    }
    std.push(Math.sqrt(sum / period));
  }
  return std;
}

export function computeBollingerBands(closes, period = 20, mult = 2.0) {
  const sma = computeSMA(closes, period);
  const std = computeStdDev(closes, sma, period);

  let upper = [];
  let lower = [];

  for (let i = 0; i < closes.length; i++) {
    if (sma[i] === null || std[i] === null) {
      upper.push(null);
      lower.push(null);
    } else {
      upper.push(sma[i] + std[i] * mult);
      lower.push(sma[i] - std[i] * mult);
    }
  }
  return { upper, lower, middle: sma };
}

// ============================================================
// 3. MOMENTUM INDICATORS (RSI, ADX, OBV)
// ============================================================

// ✅ FIXED: RSI using Correct RMA + Null Safety
export function computeRSI(close, period) {
  if (close.length < period + 1) return close.map(() => 50);

  const gains = [];
  const losses = [];

  // Delta calc
  // Перший елемент - "заглушка", бо немає зміни
  gains.push(0);
  losses.push(0);

  for (let i = 1; i < close.length; i++) {
    const change = close[i] - close[i - 1];
    gains.push(change > 0 ? change : 0);
    losses.push(change < 0 ? -change : 0);
  }

  const avgGain = computeRMA(gains, period);
  const avgLoss = computeRMA(losses, period);

  const rsi = [];
  for (let i = 0; i < close.length; i++) {
    const g = avgGain[i];
    const l = avgLoss[i];

    if (g === null || l === null) {
      rsi.push(null);
      continue;
    }

    if (l === 0) {
      rsi.push(100);
    } else {
      const rs = g / l;
      rsi.push(100 - 100 / (1 + rs));
    }
  }
  return rsi;
}

// ✅ FIXED: Canonical ADX Implementation
export function computeADX(high, low, close, period) {
  if (high.length < period * 2) return high.map(() => 0);

  const tr = [0];
  const dmPlus = [0];
  const dmMinus = [0];

  for (let i = 1; i < high.length; i++) {
    const h = high[i];
    const l = low[i];
    const prevC = close[i - 1];

    const hl = h - l;
    const hc = Math.abs(h - prevC);
    const lc = Math.abs(l - prevC);
    tr.push(Math.max(hl, hc, lc));

    const diffHigh = h - high[i - 1];
    const diffLow = low[i - 1] - l;

    if (diffHigh > diffLow && diffHigh > 0) {
      dmPlus.push(diffHigh);
      dmMinus.push(0);
    } else if (diffLow > diffHigh && diffLow > 0) {
      dmPlus.push(0);
      dmMinus.push(diffLow);
    } else {
      dmPlus.push(0);
      dmMinus.push(0);
    }
  }

  // 1. Smooth TR, +DM, -DM using proper RMA
  const trRMA = computeRMA(tr, period);
  const dmPlusRMA = computeRMA(dmPlus, period);
  const dmMinusRMA = computeRMA(dmMinus, period);

  const adx = [];
  const dxBuffer = []; // Тимчасове зберігання DX

  for (let i = 0; i < high.length; i++) {
    // Якщо RMA ще null (warmup)
    if (trRMA[i] === null || trRMA[i] === 0) {
      adx.push(null);
      dxBuffer.push(null);
      continue;
    }

    const diPlus = (dmPlusRMA[i] / trRMA[i]) * 100;
    const diMinus = (dmMinusRMA[i] / trRMA[i]) * 100;
    const sumDI = diPlus + diMinus;

    let dx = 0;
    if (sumDI !== 0) {
      dx = (Math.abs(diPlus - diMinus) / sumDI) * 100;
    }
    dxBuffer.push(dx);

    // 2. Smooth DX to get ADX
    // ADX потребує 'period' значень DX для першого розрахунку
    const requiredIdx = period * 2 - 1; // period для RMA + period для ADX

    if (i < requiredIdx) {
      adx.push(null);
    } else if (i === requiredIdx) {
      // ПЕРШЕ значення ADX = SMA від DX
      let sumDX = 0;
      for (let k = 0; k < period; k++) {
        sumDX += dxBuffer[i - k];
      }
      adx.push(sumDX / period);
    } else {
      // Наступні: (Prior ADX * (n-1) + Current DX) / n
      const prevADX = adx[i - 1];
      const nextADX = (prevADX * (period - 1) + dx) / period;
      adx.push(nextADX);
    }
  }

  // Замінюємо null на 0 в кінці, якщо це критично для логіки порівняння
  return adx.map((val) => (val === null ? 0 : val));
}

// OBV (On-Balance Volume)
export function computeOBV(closes, volumes) {
  let obv = [0];
  for (let i = 1; i < closes.length; i++) {
    const prevOBV = obv[i - 1];
    const currentClose = closes[i];
    const prevClose = closes[i - 1];
    const volume = volumes[i];

    if (currentClose > prevClose) {
      obv.push(prevOBV + volume);
    } else if (currentClose < prevClose) {
      obv.push(prevOBV - volume);
    } else {
      obv.push(prevOBV);
    }
  }
  return obv;
}

// OBV Momentum (Smoothed delta)
export function computeOBV_Momentum(obv, period = 5) {
  const deltas = obv.map((val, i) => (i === 0 ? 0 : val - obv[i - 1]));
  return computeEMA(deltas, period);
}
