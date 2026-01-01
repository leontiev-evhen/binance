// indicators.js

import {
  ATR_PERIOD,
  ADX_PERIOD,
  STROCH_K,
  STROCH_SMOOTH,
  STROCH_D,
} from "./config.js";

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

export function computeADX(highs, lows, closes, period = ADX_PERIOD) {
  const tr = new Array(highs.length).fill(NaN);
  const pdm = new Array(highs.length).fill(NaN);
  const mdm = new Array(highs.length).fill(NaN);
  for (let i = 1; i < highs.length; i++) {
    const prevClose = closes[i - 1];
    const h = highs[i],
      l = lows[i];
    const prevH = highs[i - 1],
      prevL = lows[i - 1];
    tr[i] = Math.max(h - l, Math.abs(h - prevClose), Math.abs(l - prevClose));
    const upMove = h - prevH;
    const downMove = prevL - l;
    pdm[i] = upMove > downMove && upMove > 0 ? upMove : 0;
    mdm[i] = downMove > upMove && downMove > 0 ? downMove : 0;
  }
  const smoothTR = smmaArray(tr, period);
  const smoothPDM = smmaArray(pdm, period);
  const smoothMDM = smmaArray(mdm, period);
  const pdi = new Array(highs.length).fill(NaN);
  const mdi = new Array(highs.length).fill(NaN);
  const dx = new Array(highs.length).fill(NaN);
  for (let i = period; i < highs.length; i++) {
    const sTR = smoothTR[i];
    if (sTR === 0 || !isFinite(sTR)) {
      pdi[i] = pdi[i - 1] || 0;
      mdi[i] = mdi[i - 1] || 0;
    } else {
      pdi[i] = (smoothPDM[i] / sTR) * 100;
      mdi[i] = (smoothMDM[i] / sTR) * 100;
    }

    const diSum = pdi[i] + mdi[i];
    if (!isFinite(diSum) || diSum === 0) {
      dx[i] = 0;
    } else {
      dx[i] = (Math.abs(pdi[i] - mdi[i]) / diSum) * 100;
    }
  }
  const adx = smmaArray(dx, period);
  return { adx, pdi, mdi };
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
    if (denom === 0) {
      raw[i] = closes[i] === hh ? 100 : 0;
    } else {
      raw[i] = ((closes[i] - ll) / denom) * 100;
    }
  }
  return raw;
}

export function computeStoch(highs, lows, closes) {
  const rawK = computeRawK(highs, lows, closes, STROCH_K);
  const K = smmaArray(rawK, STROCH_SMOOTH);
  const D = smmaArray(K, STROCH_D);
  return { K, D };
}

export function detectCrossover(K, D) {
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
  const EPS = 0.0001;
  if (kPrev < dPrev - EPS && kLast > dLast + EPS) return "bull";
  if (kPrev > dPrev + EPS && kLast < dLast - EPS) return "bear";
  return null;
}

export function computeATR(highs, lows, closes, period = ATR_PERIOD) {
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
