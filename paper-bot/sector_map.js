// sector_map.js
// V3: Новий модуль для диверсифікації (Виправлення П.3)
// Надає "сектор" для кожної пари.
// Мета: уникнути одночасної торгівлі BTC, ETH, SOL.

// Карта секторів (може розширюватись)
const SECTOR_MAP = {
  // Layer 1 (L1)
  "BTC/USDT": "L1",
  "ETH/USDT": "L1",
  "SOL/USDT": "L1",
  "NEAR/USDT": "L1",
  "TIA/USDT": "L1",

  // Privacy
  "XMR/USDT": "Privacy",
  "ZEC/USDT": "Privacy",
  "DASH/USDT": "Privacy",
  "ZEN/USDT": "Privacy",

  // Infrastructure & Storage (Infra)
  "FLUX/USDT": "Infra",
  "FIL/USDT": "Infra",
  "AR/USDT": "Infra",
  "ICP/USDT": "Infra",
  "LTC/USDT": "Infra", // (Можна класифікувати як L1 або Infra/Payments)

  // DeFi
  "KAVA/USDT": "DeFi",
  "UNI/USDT": "DeFi",
  "AAVE/USDT": "DeFi",
  "LDO/USDT": "DeFi",
  "RESOLV/USDT": "DeFi",
  "LAYER/USDT": "DeFi",
  "XRP/USDT": "DeFi",

  // Layer 2 (L2)
  "OP/USDT": "L2",
  "ARB/USDT": "L2",
  "LSK/USDT": "L2",
  "ZK/USDT": "L2",

  // AI
  "TAO/USDT": "AI",
  "FET/USDT": "AI",
  "RNDR/USDT": "AI",

  // GameFi / Metaverse
  "ILV/USDT": "GameFi",
  "SAND/USDT": "GameFi",
  "MANA/USDT": "GameFi",

  // Meme
  "DOGE/USDT": "Meme",
  "PEPE/USDT": "Meme",
  "TRUMP/USDT ": "Meme",

  // layer-2
  "STRK/USDT": "L2",
  "COTI/USDT": "L2",
};

/**
 * Повертає сектор для символу.
 * @param {string} symbol (напр. 'BTC/USDT')
 * @returns {string} Сектор (напр. 'L1') або 'Other'.
 */
export function getSector(symbol) {
  return SECTOR_MAP[symbol] || "Other";
}
