// ==========================================
// BOT SNIPER 6 - SPOT SNIPER TERMINAL - FINAL
// 5 Bursa x 2 Slot = 10 Slot
// Order MANUAL | TP MANUAL | SL MANUAL
// API per bursa dari dashboard | ON/OFF per bursa
// NV & G2G - Dibuat lagi nanti
// ==========================================
require('dotenv').config();
const ccxt = require('ccxt');
const WebSocket = require('ws');
const http = require('http');
const fs = require('fs');
const path = require('path');

const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN || '';
const TELEGRAM_CHAT_ID = process.env.TELEGRAM_CHAT_ID || '';
const HTTP_PORT = Number(process.env.PORT || 8080);
const API_TOKEN = process.env.API_TOKEN || '';

const EXCHANGES = ['binance', 'okx', 'bybit', 'mexc', 'bingx'];
const SLOTS_PER_EXCHANGE = 2;
const MAX_SLOT = EXCHANGES.length * SLOTS_PER_EXCHANGE;

const DEFAULT_TRADING = {
  orderAmountUSDT: 30,
  tp1Pct: 1000, tp1SellPct: 50,
  tp2Pct: 5000, tp2SellPct: 50,
  tp3Pct: 10000, tp3SellPct: 100,
  slEnabled: false,
  slPct: -30,
};

const MARKET_POLL_MS = 10000;
const TICKER_POLL_MS = 1000;
const SALDO_POLL_MS = 15000;
const CEK_SLOT_MS = 15000;
const CANDLE_INTERVAL_MS = 60000;
const MAX_CANDLES = 45;
const TIMEOUT_POOL_MS = 700;
const DEV_ID_LIMIT = 100;
const MAX_LOGS = 100;

// FIX ARSITEKTUR: 1 instance = 1 komunitas/robot. Isolasi via DATA_DIR.
// Tiap komunitas jalan di folder/VPS sendiri, atau set DATA_DIR=/path/komunitas-A
// agar sniper_config, slot, history, udah_dibeli tidak tercampur antar komunitas.
// Jika DATA_DIR tidak di-set, pakai __dirname (folder robot ini) — tetap terisolasi per folder.
const DATA_DIR = process.env.DATA_DIR ? path.resolve(process.env.DATA_DIR) : __dirname;
try { if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true }); } catch (_) {}
const INSTANCE_ID = process.env.INSTANCE_ID || path.basename(DATA_DIR) || 'bot-sniper-6';
const FILE_SUDAH_DIBELI = path.join(DATA_DIR, 'udah_dibeli_6.json');
const FILE_SLOT = path.join(DATA_DIR, 'slot_6.json');
const FILE_CA_IDS = path.join(DATA_DIR, 'sniper_ca_ids_6.json');
const FILE_DEV_IDS = path.join(DATA_DIR, 'sniper_wallet_dev_100_6.json');
const FILE_SNIPER_CONFIG = path.join(DATA_DIR, 'sniper_config_6.json');
const FILE_HISTORY = path.join(DATA_DIR, 'history_6.json');
const FILE_INDEX_HTML = path.join(__dirname, 'index.html');
const FILE_COUNTER = path.join(DATA_DIR, 'counter_6.json');
const FILE_STATS = path.join(DATA_DIR, 'stats_6.json'); // file tim: fallback migrasi totalBuys

function muatCounterTotalBuys() {
  try { if (fs.existsSync(FILE_COUNTER)) { const raw = JSON.parse(fs.readFileSync(FILE_COUNTER, 'utf8')); const v = Number(raw.totalBuys || 0); if (v > 0) return v; } } catch (_) {}
  try { if (fs.existsSync(FILE_STATS)) { const raw = JSON.parse(fs.readFileSync(FILE_STATS, 'utf8')); return Number(raw.totalBuys || 0) || 0; } } catch (_) {}
  return 0;
}
function simpanCounterTotalBuys(v) { const val = Number(v || 0); try { fs.writeFileSync(FILE_COUNTER, JSON.stringify({ totalBuys: val, updatedAt: new Date().toISOString() })); } catch (e) { pushLog('COUNTER', `Gagal simpan counter_6.json: ${e.message}`); } try { fs.writeFileSync(FILE_STATS, JSON.stringify({ totalBuys: val }, null, 2)); } catch (_) {} }
let totalBuysCounter = muatCounterTotalBuys();
function getApiKeysMasked() {
  const out = {};
  for (const ex of EXCHANGES) { const a = getApiForExchange(ex); out[ex] = { hasKey: a.hasKey, fromDashboard: a.fromDashboard, enabled: isExchangeEnabled(ex), maskedKey: a.maskedKey }; }
  return out;
}

const startedAt = Date.now();
const logsBuffer = [];
function pushLog(exchange, line) {
  const tag = String(exchange || 'SYSTEM').toUpperCase();
  const msg = String(line ?? '');
  console.log(`[${tag}] ${msg}`);
  logsBuffer.unshift({ exchange: tag, line: msg, ts: Date.now() });
  if (logsBuffer.length > MAX_LOGS) logsBuffer.length = MAX_LOGS;
}
function clampNum(v, min, max, fallback) {
  const n = Number(v);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, n));
}
function normalizeTrading(raw) {
  const t = { ...DEFAULT_TRADING, ...(raw || {}) };
  t.orderAmountUSDT = clampNum(t.orderAmountUSDT, 1, 100000, 30);
  t.tp1Pct = clampNum(t.tp1Pct, 0, 1000000, 1000);
  t.tp1SellPct = clampNum(t.tp1SellPct, 0, 100, 50);
  t.tp2Pct = clampNum(t.tp2Pct, 0, 1000000, 5000);
  t.tp2SellPct = clampNum(t.tp2SellPct, 0, 100, 50);
  t.tp3Pct = clampNum(t.tp3Pct, 0, 1000000, 10000);
  t.tp3SellPct = clampNum(t.tp3SellPct, 0, 100, 100);
  t.slEnabled = Boolean(t.slEnabled);
  let sl = Number(t.slPct);
  if (!Number.isFinite(sl)) sl = -30;
  if (sl > 0) sl = -sl; // 30 -> -30, biar tidak langsung trigger
  if (sl === 0) sl = -30;
  t.slPct = clampNum(sl, -99, -1, -30);
  return t;
}
function buatSlotKosong(nomor, modalDefault) {
  return { slotId: nomor, status: 'kosong', symbol: null, hargaBeli: 0, jumlahTerbeli: 0, modalUSDT: modalDefault, tpOrders: [], realizedPnlLama: 0, tpGagal: false, waktuBeli: null, kecepatanDetik: null };
}
function buatStrukturSlotsAwal(modalDefault) {
  const obj = {};
  for (const exId of EXCHANGES) obj[exId] = Array.from({ length: SLOTS_PER_EXCHANGE }, (_, i) => buatSlotKosong(i + 1, modalDefault));
  return obj;
}

// --- CONFIG ---
function defaultSniperConfig() {
  const apiKeys = {};
  const exchangeEnabled = {};
  for (const ex of EXCHANGES) {
    apiKeys[ex] = { key: '', secret: '', passphrase: '', hasKey: false };
    exchangeEnabled[ex] = true;
  }
  return { devFilterEnabled: false, trading: { ...DEFAULT_TRADING }, apiKeys, exchangeEnabled, updatedAt: new Date().toISOString() };
}
function muatSniperConfig() {
  try {
    if (!fs.existsSync(FILE_SNIPER_CONFIG)) return defaultSniperConfig();
    const raw = JSON.parse(fs.readFileSync(FILE_SNIPER_CONFIG, 'utf8'));
    const base = defaultSniperConfig();
    return {
      devFilterEnabled: Boolean(raw.devFilterEnabled),
      trading: normalizeTrading(raw.trading || {}),
      apiKeys: { ...base.apiKeys, ...(raw.apiKeys || {}) },
      exchangeEnabled: { ...base.exchangeEnabled, ...(raw.exchangeEnabled || {}) },
      updatedAt: raw.updatedAt || new Date().toISOString(),
    };
  } catch (e) { pushLog('CONFIG', `Gagal baca sniper_config_6.json: ${e.message}`); return defaultSniperConfig(); }
}
function simpanSniperConfig(cfg) {
  try {
    const payload = { devFilterEnabled: Boolean(cfg.devFilterEnabled), trading: normalizeTrading(cfg.trading), apiKeys: cfg.apiKeys, exchangeEnabled: cfg.exchangeEnabled, updatedAt: new Date().toISOString() };
    fs.writeFileSync(FILE_SNIPER_CONFIG, JSON.stringify(payload, null, 2));
  } catch (e) { pushLog('CONFIG', `Gagal simpan sniper_config_6.json: ${e.message}`); }
}
let sniperCfg = muatSniperConfig();
let devFilterEnabled = sniperCfg.devFilterEnabled;
function getTrading() { return normalizeTrading(sniperCfg.trading); }
function getOrderAmount() { return getTrading().orderAmountUSDT; }

// --- STATE FILES ---
function muatSudahDibeli() {
  try { if (!fs.existsSync(FILE_SUDAH_DIBELI)) return new Set(); const raw = JSON.parse(fs.readFileSync(FILE_SUDAH_DIBELI, 'utf8')); return new Set(Array.isArray(raw) ? raw : []); }
  catch (e) { pushLog('STATE', `Gagal baca riwayat beli: ${e.message}`); return new Set(); }
}
function simpanSudahDibeli(s) { try { fs.writeFileSync(FILE_SUDAH_DIBELI, JSON.stringify([...s], null, 2)); } catch (e) { pushLog('STATE', `Gagal simpan riwayat beli: ${e.message}`); } }
function resetSudahDibeli() {
  udahDibeli.clear();
  try { if (fs.existsSync(FILE_SUDAH_DIBELI)) fs.unlinkSync(FILE_SUDAH_DIBELI); } catch (e) { pushLog('STATE', `Gagal hapus udah_dibeli_6.json: ${e.message}`); }
  pushLog('SYSTEM', 'Daftar udah_dibeli_6 telah di-RESET.');
}
function muatSlotsPerBursa() {
  const modal = getOrderAmount();
  const defMap = buatStrukturSlotsAwal(modal);
  try {
    if (!fs.existsSync(FILE_SLOT)) return defMap;
    const raw = JSON.parse(fs.readFileSync(FILE_SLOT, 'utf8'));
    if (!raw || typeof raw !== 'object') return defMap;
    for (const exId of EXCHANGES) {
      const list = Array.isArray(raw[exId]) ? raw[exId] : [];
      defMap[exId] = Array.from({ length: SLOTS_PER_EXCHANGE }, (_, idx) => {
        const saved = list.find((s) => s && Number(s.slotId) === idx + 1) || list[idx];
        if (!saved || saved.status !== 'aktif') return buatSlotKosong(idx + 1, modal);
        return { slotId: idx + 1, status: 'aktif', symbol: saved.symbol || null, hargaBeli: Number(saved.hargaBeli || 0), jumlahTerbeli: Number(saved.jumlahTerbeli || 0), modalUSDT: Number(saved.modalUSDT || modal), tpOrders: Array.isArray(saved.tpOrders) ? saved.tpOrders : [], realizedPnlLama: Number(saved.realizedPnlLama || 0), tpGagal: Boolean(saved.tpGagal), waktuBeli: saved.waktuBeli || null, kecepatanDetik: saved.kecepatanDetik != null ? Number(saved.kecepatanDetik) : null };
      });
    }
    return defMap;
  } catch (e) { pushLog('SLOT', `Gagal baca slot_6.json, pakai default: ${e.message}`); return defMap; }
}
function simpanSlotsPerBursa(m) { try { fs.writeFileSync(FILE_SLOT, JSON.stringify(m, null, 2)); } catch (e) { pushLog('SLOT', `Gagal simpan slot_6.json: ${e.message}`); } }
function muatHistory() {
  try {
    if (!fs.existsSync(FILE_HISTORY)) return [];
    const raw = JSON.parse(fs.readFileSync(FILE_HISTORY, 'utf8'));
    if (!Array.isArray(raw)) return [];
    return raw.map((item) => ({ ...item, type: ['BELI','TP','SL','SELL'].includes(item.type) ? item.type : (item.type === 'TP' ? 'TP' : 'BELI') }));
  } catch (_) { return []; }
}
function simpanHistory(list) { try { fs.writeFileSync(FILE_HISTORY, JSON.stringify(list.slice(-500), null, 2)); } catch (e) { pushLog('HISTORY', `Gagal simpan history_6.json: ${e.message}`); } }
function catatHistoryEntry(entry) {
  const _t = ['BELI','TP','SL','SELL'].includes(entry.type) ? entry.type : (entry.type === 'TP' ? 'TP' : 'BELI');
  const item = { id: `${Date.now()}-${Math.random().toString(36).slice(2, 7)}`, type: _t, exchange: String(entry.exchange || 'BINANCE').toUpperCase(), pair: entry.pair || '-', beliHarga: entry.beliHarga ?? '-', jualHold: entry.jualHold || 'HOLD', untungRugi: Number(entry.untungRugi || 0), kecepatanDetik: entry.kecepatanDetik != null ? Number(entry.kecepatanDetik) : null, timestamp: entry.timestamp || Date.now() };
  historyList.push(item); simpanHistory(historyList); return item;
}
function isValidCaEntry(rawEntry) {
  const s = String(rawEntry || '').trim(); if (!s) return false;
  const parts = s.split(':'); const addr = parts.length > 1 ? parts.slice(1).join(':').trim() : s;
  return /^0x[a-fA-F0-9]{40}$/.test(addr) || /^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(addr);
}
function muatCaIds() { try { if (!fs.existsSync(FILE_CA_IDS)) return []; const raw = JSON.parse(fs.readFileSync(FILE_CA_IDS, 'utf8')); return Array.isArray(raw) ? raw.map((x) => String(x || '').trim()).filter(isValidCaEntry) : []; } catch (_) { return []; } }
function simpanCaIds(listInput) {
  const merged = (Array.isArray(listInput) ? listInput : []).map((x) => String(x || '').trim()).filter(isValidCaEntry);
  try { fs.writeFileSync(FILE_CA_IDS, JSON.stringify(merged, null, 2)); } catch (e) { pushLog('SNIPER-CA', `Gagal simpan CA: ${e.message}`); } return merged;
}
function muatDevIds100() {
  const kosong100 = Array.from({ length: DEV_ID_LIMIT }, () => '');
  try { if (!fs.existsSync(FILE_DEV_IDS)) return kosong100; const raw = JSON.parse(fs.readFileSync(FILE_DEV_IDS, 'utf8')); if (!Array.isArray(raw)) return kosong100; return Array.from({ length: DEV_ID_LIMIT }, (_, i) => String(raw[i] || '').trim()); } catch (_) { return kosong100; }
}
function simpanDevIds100(list100) {
  const normalized = Array.from({ length: DEV_ID_LIMIT }, (_, i) => Array.isArray(list100) ? String(list100[i] || '').trim() : '');
  try { fs.writeFileSync(FILE_DEV_IDS, JSON.stringify(normalized, null, 2)); } catch (e) { pushLog('SNIPER-DEV', `Gagal simpan Dev: ${e.message}`); } return normalized;
}
let sniperWalletDevTersembunyi = true; let sniperWalletDevAktif = false;
function bukaSniperWalletDevLewatId() { sniperWalletDevTersembunyi = false; sniperWalletDevAktif = true; return { visible: true, active: true, totalSlots: DEV_ID_LIMIT, ids: devIds100 }; }

let caIds = muatCaIds();
let devIds100 = muatDevIds100();
let historyList = muatHistory();
const udahDibeli = muatSudahDibeli();
const slotsPerBursa = muatSlotsPerBursa();
const sedangDiproses = new Set();
const pendingCandidates = new Map(); // exId -> Set(symbol) — listing saat slot penuh, di-retry saat slot kosong (FIX: versi tim membuangnya)
function tambahPending(exId, symbol) { if (!pendingCandidates.has(exId)) pendingCandidates.set(exId, new Set()); pendingCandidates.get(exId).add(symbol); }
function hapusPending(exId, symbol) { const s = pendingCandidates.get(exId); if (s) { s.delete(symbol); if (s.size === 0) pendingCandidates.delete(exId); } }
const marketSpotLamaPerEx = new Map();
const hargaWS = new Map();
const subscribedKeys = new Set();
const saldoFreePerEx = new Map();
const saldoFailStreakPerEx = new Map();
const candleSeries = [];
const pnlHistorySeries = [];
let sedangPolling = false, sedangPollingTicker = false, sedangPollingSaldo = false, sedangCekSlot = false;
let terakhirAdaListing = Date.now();
let wsSubId = 1;

// --- CLIENTS ---
const clients = new Map();
const wsPerEx = new Map();
const reconnectTimersPerEx = new Map();
function getMaskedKey(exId) {
  const cfg = sniperCfg.apiKeys && sniperCfg.apiKeys[exId];
  const k = cfg && cfg.key ? String(cfg.key) : '';
  if (!k) return '';
  if (k.length <= 4) return '****';
  return '****' + k.slice(-4); // FIX: jangan bocorkan 3 char depan seperti versi tim (abc...xyz)
}
function getApiForExchange(exId) {
  const saved = sniperCfg.apiKeys?.[exId] || {};
  const upper = exId.toUpperCase();
  const key = (saved.key || '').trim() || process.env[`${upper}_API_KEY`] || '';
  const secret = (saved.secret || '').trim() || process.env[`${upper}_SECRET`] || '';
  const passphrase = (saved.passphrase || '').trim() || process.env[`${upper}_PASSWORD`] || process.env[`${upper}_PASSPHRASE`] || '';
  return { key, secret, passphrase, hasKey: Boolean(key && secret), fromDashboard: Boolean((saved.key || '').trim()), maskedKey: getMaskedKey(exId), hasPassphrase: Boolean(passphrase) };
}
function buatClientBursa(exId) {
  const { key, secret, passphrase } = getApiForExchange(exId);
  const opts = { apiKey: key || undefined, secret: secret || undefined, enableRateLimit: true, options: { defaultType: 'spot' } };
  if (passphrase) opts.password = passphrase;
  const Cls = ccxt[exId];
  if (!Cls) throw new Error(`Bursa ${exId} tidak didukung CCXT`);
  return new Cls(opts);
}
function rebuildClients() {
  for (const exId of EXCHANGES) {
    try { clients.set(exId, buatClientBursa(exId)); } catch (e) { pushLog(exId, `Gagal rebuild client: ${e.message}`); }
  }
}
for (const exId of EXCHANGES) { clients.set(exId, buatClientBursa(exId)); marketSpotLamaPerEx.set(exId, new Set()); saldoFreePerEx.set(exId, 0); saldoFailStreakPerEx.set(exId, 0); }
function isExchangeEnabled(exId) { return sniperCfg.exchangeEnabled?.[exId] !== false; }

function kirimTelegram(pesan) {
  if (!TELEGRAM_BOT_TOKEN || !TELEGRAM_CHAT_ID) return;
  fetch(`https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ chat_id: TELEGRAM_CHAT_ID, text: pesan }), signal: AbortSignal.timeout(2000) }).catch((e) => pushLog('TELEGRAM', `Gagal kirim: ${e.message}`));
}
function cariSlotKosongBursa(exId) { const list = slotsPerBursa[exId] || []; return list.find((s) => s.status === 'kosong') || null; }
function hitungSlotAktifBursa(exId) { return (slotsPerBursa[exId] || []).filter((s) => s.status === 'aktif').length; }
function hitungTotalSlotAktif() { return EXCHANGES.reduce((sum, exId) => sum + hitungSlotAktifBursa(exId), 0); }
function ringkasanSlot() {
  return EXCHANGES.map((exId) => { const list = slotsPerBursa[exId] || []; return `${exId.toUpperCase()}(${list.map((s) => s.status === 'aktif' ? `S${s.slotId}:${s.symbol}${s.tpGagal ? '[TP-GAGAL]' : ''}` : `S${s.slotId}:KOSONG`).join(',')})`; }).join(' | ');
}
function bangunDataBlunderSpider() {
  const aktifDev = devIds100.filter((x) => x && x.trim().length > 0);
  const aktifCa = caIds.filter((x) => x && x.trim().length > 0);
  return { source: 'UNVERIFIED_ONCHAIN', devHoldingPct: null, blunderHoldingPct: null, devFilterEnabled, devConfiguredCount: aktifDev.length, caConfiguredCount: aktifCa.length, sniperDevVisible: !sniperWalletDevTersembunyi, sniperDevActive: sniperWalletDevAktif, totalDevSlots: DEV_ID_LIMIT, splits: [] };
}
function parseCaEntry(rawEntry) {
  const clean = String(rawEntry || '').trim(); if (!clean) return null;
  if (clean.includes(':')) { const idx = clean.indexOf(':'); return { symbol: clean.slice(0, idx).trim().toUpperCase() || null, address: clean.slice(idx + 1).trim() || null }; }
  return { symbol: null, address: clean };
}
function cekBlunderUntukKoin(symbol) {
  const base = String(symbol || '').split('/')[0].toUpperCase();
  const devWallets = [];
  for (const entry of devIds100) {
    const s = String(entry || '').trim();
    if (!s) continue;
    const idx = s.indexOf(':');
    if (idx <= 0) continue;
    const wallet = s.slice(0, idx).trim();
    const token = s.slice(idx + 1).trim().toUpperCase();
    if (token === base) devWallets.push(wallet);
  }
  const caEntry = (caIds || []).find((c) => { const parsed = parseCaEntry(c); return parsed && parsed.symbol === base; }) || null;
  return { symbol: base, pair: symbol, devMatch: devWallets.length > 0, devCount: devWallets.length, devWallets: devWallets.slice(0, 5), caMatch: Boolean(caEntry), caEntry: caEntry || null, status: devWallets.length > 0 ? 'TERDETEKSI' : (caEntry ? 'CA COCOK' : 'TIDAK TERDETEKSI') };
}
function cocokDenganCa(symbol, caList) {
  const validList = (Array.isArray(caList) ? caList : []).filter(isValidCaEntry);
  if (validList.length === 0) return true;
  const upperSym = String(symbol || '').toUpperCase(); const baseSym = upperSym.split('/')[0];
  const entriesWithSymbol = validList.map(parseCaEntry).filter((p) => p && Boolean(p.symbol));
  if (entriesWithSymbol.length === 0) { pushLog('SNIPER-CA', 'WARNING: CA tanpa simbol, filter tidak aktif'); return true; }
  return entriesWithSymbol.some((p) => p.symbol === baseSym || p.symbol === upperSym);
}
async function cekWalletDevCocok(symbol, devList) {
  if (!devFilterEnabled) return true;
  const aktifDev = (Array.isArray(devList) ? devList : []).map((x) => String(x || '').trim()).filter((x) => x.length > 0);
  if (aktifDev.length === 0) return true;
  const baseToken = String(symbol || '').split('/')[0].toUpperCase();
  return aktifDev.some((entry) => { const u = entry.toUpperCase(); return u.endsWith(`:${baseToken}`) || u.endsWith(`/${baseToken}`); });
}
async function cekSaldoUSDTBebas(client, exId, { logOnError = true } = {}) {
  // FIX D: ON tapi hasKey==false -> saldo/order privat OFF, feed publik tetap jalan. Jangan panggil fetchBalance privat.
  if (!getApiForExchange(exId).hasKey) { saldoFreePerEx.set(exId, 0); return 0; }
  try {
    const balance = await client.fetchBalance({ type: 'spot' });
    const freeUSDT = Number(balance?.USDT?.free ?? balance?.free?.USDT ?? 0);
    const val = Number.isNaN(freeUSDT) ? 0 : freeUSDT;
    saldoFreePerEx.set(exId, val); saldoFailStreakPerEx.set(exId, 0); return val;
  } catch (e) {
    const next = (saldoFailStreakPerEx.get(exId) || 0) + 1; saldoFailStreakPerEx.set(exId, next);
    if (logOnError || next >= 3) pushLog(exId, `Gagal cek saldo USDT (${next}x): ${e.message}`);
    return saldoFreePerEx.get(exId) || 0;
  }
}
async function pollSemuaSaldoBerkala() {
  if (sedangPollingSaldo) return; sedangPollingSaldo = true;
  try { for (const exId of EXCHANGES) { if (!isExchangeEnabled(exId)) continue; await cekSaldoUSDTBebas(clients.get(exId), exId, { logOnError: false }); } } finally { sedangPollingSaldo = false; }
}
async function requestDexScreener(query) {
  for (let attempt = 1; attempt <= 2; attempt++) {
    try {
      const res = await fetch(`https://api.dexscreener.com/latest/dex/search?q=${encodeURIComponent(query)}`, { signal: AbortSignal.timeout(TIMEOUT_POOL_MS) });
      if (!res.ok) { if (attempt === 2) return { ok: false, reason: `HTTP ${res.status}` }; continue; }
      return { ok: true, data: await res.json() };
    } catch (e) { if (attempt === 2) return { ok: false, reason: e.message }; }
  }
  return { ok: false, reason: 'UNKNOWN' };
}
async function cekFilterPoolKedua(symbol) {
  const token = symbol.split('/')[0].toUpperCase();
  const matchedRaw = caIds.find((c) => { const p = parseCaEntry(c); return p && (!p.symbol || p.symbol === token); });
  const parsedCa = matchedRaw ? parseCaEntry(matchedRaw) : null;
  const addrFilter = parsedCa?.address ? parsedCa.address.toUpperCase() : null;
  const query = addrFilter || token;
  const resp = await requestDexScreener(query);
  if (!resp.ok) { pushLog('FILTER-POOL', `${token} gagal/timeout (${resp.reason}) setelah 1x retry -> SKIP demi aman`); return false; }
  const pairs = Array.isArray(resp.data?.pairs) ? resp.data.pairs : [];
  if (pairs.length === 0) { pushLog('FILTER-POOL', `${token} TIDAK ADA POOL SAMA SEKALI -> FRESH, BELI!`); return true; }
  const cocok = pairs.filter((p) => { if (!p || !p.baseToken) return false; if (addrFilter) return String(p.baseToken.address || '').toUpperCase() === addrFilter; return typeof p.baseToken.symbol === 'string' && p.baseToken.symbol.toUpperCase() === token; });
  if (cocok.length === 0) { pushLog('FILTER-POOL', `${token} Tidak ada pool cocok -> FRESH, BELI!`); return true; }
  pushLog('FILTER-POOL', `${token} SUDAH ADA POOL (${cocok.length} pool) -> SKIP, EXIT LIQUIDITY`); return false;
}
function kirimSubWS(exId, socket, symbol) {
  if (!socket || socket.readyState !== WebSocket.OPEN) return;
  if (exId === 'binance') { const clean = symbol.replace('/', '').toLowerCase(); socket.send(JSON.stringify({ method: 'SUBSCRIBE', params: [`${clean}@ticker`], id: wsSubId++ })); }
}
function nyalainWSBursa(exId) {
  const prev = reconnectTimersPerEx.get(exId); if (prev) { clearTimeout(prev); reconnectTimersPerEx.delete(exId); }
  if (exId !== 'binance') { pushLog(exId, 'Feed ticker polling 1s aktif.'); return; }
  const socket = new WebSocket('wss://stream.binance.com:9443/ws'); wsPerEx.set(exId, socket);
  socket.on('open', () => { pushLog('BINANCE', 'Terhubung ke Binance Spot WebSocket.'); for (const key of subscribedKeys) if (key.startsWith(`${exId}:`)) kirimSubWS(exId, socket, key.slice(exId.length + 1)); });
  socket.on('message', (raw) => { try { const msg = JSON.parse(raw.toString()); const symRaw = msg?.s; const harga = parseFloat(msg?.c); if (symRaw && !Number.isNaN(harga) && harga > 0) { const upper = String(symRaw).toUpperCase(); if (upper.endsWith('USDT')) { const base = upper.slice(0, -4); const pairKey = `${exId}:${base}/USDT`; hargaWS.set(pairKey, harga); if (pairKey === 'binance:BTC/USDT') catatTickCandle(harga); } } } catch (_) {} });
  socket.on('close', () => { pushLog('BINANCE', 'WS terputus, reconnect dalam 3 detik...'); reconnectTimersPerEx.set(exId, setTimeout(() => nyalainWSBursa(exId), 3000)); });
  socket.on('error', (e) => pushLog('BINANCE', `WS Error: ${e.message}`));
}
function nyalainSemuaWS() { for (const exId of EXCHANGES) nyalainWSBursa(exId); }
function subscribeWS(exId, symbol) { const key = `${exId}:${symbol}`; subscribedKeys.add(key); kirimSubWS(exId, wsPerEx.get(exId), symbol); }
function catatTickCandle(px) {
  if (!Number.isFinite(px) || px <= 0) return; const now = Date.now();
  const prev = candleSeries.length > 0 ? candleSeries[candleSeries.length - 1] : null;
  if (!prev || now - prev.ts >= CANDLE_INTERVAL_MS) { candleSeries.push({ o: px, h: px, l: px, c: px, ts: now }); if (candleSeries.length > MAX_CANDLES) candleSeries.shift(); }
  else { prev.h = Math.max(prev.h, px); prev.l = Math.min(prev.l, px); prev.c = px; }
}
async function pollTickerEmpatBursaLain() {
  if (sedangPollingTicker) return; sedangPollingTicker = true;
  const nonBinance = ['okx', 'bybit', 'mexc', 'bingx']; const coreSyms = ['BTC/USDT', 'ETH/USDT', 'SOL/USDT'];
  try {
    for (const exId of nonBinance) {
      if (!isExchangeEnabled(exId)) continue;
      const client = clients.get(exId); if (!client) continue;
      const targets = new Set(coreSyms);
      for (const slot of slotsPerBursa[exId] || []) if (slot.status === 'aktif' && slot.symbol) targets.add(slot.symbol);
      for (const sym of targets) { try { const t = await client.fetchTicker(sym); const px = Number(t?.last ?? t?.close ?? t?.ask ?? 0); if (Number.isFinite(px) && px > 0) hargaWS.set(`${exId}:${sym}`, px); } catch (_) {} }
    }
    const btcPx = hargaWS.get('binance:BTC/USDT') || hargaWS.get('okx:BTC/USDT') || hargaWS.get('bybit:BTC/USDT');
    if (btcPx) catatTickCandle(btcPx);
  } finally { sedangPollingTicker = false; }
}
function formatHarga(client, symbol, harga) { try { return Number(client.priceToPrecision(symbol, harga)); } catch (_) { return harga; } }
function formatJumlah(client, symbol, jumlah) { try { return Number(client.amountToPrecision(symbol, jumlah)); } catch (_) { return jumlah; } }
async function ensureMarketLoaded(client, symbol) {
  try { await client.loadMarkets(); } catch (_) {}
  try { return client.market(symbol); } catch (_) { return null; }
}

// --- TP MANUAL + SL MANUAL ---
async function pasangTPBertingkatUntukSlot(client, exId, slot, symbol, hargaBeli, jumlahTerbeli) {
  const t = getTrading();
  await ensureMarketLoaded(client, symbol);
  const market = (() => { try { return client.market(symbol); } catch (_) { return null; } })();
  const minAmount = market?.limits?.amount?.min ?? 0;
  const daftarTP = [
    { harga: formatHarga(client, symbol, hargaBeli * (1 + Number(t.tp1Pct) / 100)), jumlahRaw: jumlahTerbeli * (Number(t.tp1SellPct) / 100), label: `TP1 ${t.tp1Pct}% (${t.tp1SellPct}%)` },
    { harga: formatHarga(client, symbol, hargaBeli * (1 + Number(t.tp2Pct) / 100)), jumlahRaw: null, label: `TP2 ${t.tp2Pct}% (${t.tp2SellPct}% sisa)` },
    { harga: formatHarga(client, symbol, hargaBeli * (1 + Number(t.tp3Pct) / 100)), jumlahRaw: null, label: `TP3 ${t.tp3Pct}% (${t.tp3SellPct}% sisa)` },
  ];
  // Hitung qty bertingkat dari sisa, bukan dari total terus
  let sisa = jumlahTerbeli;
  const qty1 = formatJumlah(client, symbol, sisa * (Number(t.tp1SellPct) / 100)); sisa = Math.max(0, sisa - qty1);
  const qty2 = formatJumlah(client, symbol, sisa * (Number(t.tp2SellPct) / 100)); sisa = Math.max(0, sisa - qty2);
  const qty3 = formatJumlah(client, symbol, sisa * (Number(t.tp3SellPct) / 100));
  daftarTP[0].jumlah = qty1; daftarTP[1].jumlah = qty2; daftarTP[2].jumlah = qty3;
  const tpTercatat = []; let adaGagalTP = false; let adaYangDipasang = false;
  for (const tp of daftarTP) {
    // FIX: qty 0 karena sengaja 0% atau sisa habis -> SKIP, bukan GAGAL
    if (!tp.jumlah || tp.jumlah <= 0) { pushLog(exId, `SLOT ${slot.slotId} ${tp.label} di-SKIP (Qty 0, sisa habis / Sell 0%)`); continue; }
    try {
      if (minAmount > 0 && tp.jumlah < minAmount) throw new Error(`Qty TP (${tp.jumlah}) di bawah minimum (${minAmount})`);
      if (!tp.harga || tp.harga <= 0) throw new Error('Harga TP tidak valid');
      const orderTP = await client.createLimitSellOrder(symbol, tp.jumlah, tp.harga);
      tpTercatat.push({ id: orderTP?.id || null, label: tp.label, harga: tp.harga, jumlah: tp.jumlah, filledQty: 0, realizedPnl: 0, status: 'open' });
      adaYangDipasang = true;
      pushLog(exId, `SLOT ${slot.slotId} ${tp.label} terpasang @ ${tp.harga} (Qty: ${tp.jumlah})`);
    } catch (e) { adaGagalTP = true; pushLog(exId, `SLOT ${slot.slotId} GAGAL pasang ${tp.label} ${symbol}: ${e.message}`); }
  }
  if (!adaYangDipasang) adaGagalTP = true;
  return { tpTercatat, tpGagal: adaGagalTP };
}
async function pasangTPUlangSlot(exIdRaw, slotIdRaw) {
  const exId = String(exIdRaw || '').toLowerCase(); const slotId = Number(slotIdRaw);
  const client = clients.get(exId); const list = slotsPerBursa[exId] || []; const slot = list.find((s) => Number(s.slotId) === slotId);
  if (!client || !slot || slot.status !== 'aktif' || !slot.symbol) throw new Error('Slot tidak aktif atau tidak ditemukan');
  const pnlTpLama = (slot.tpOrders || []).reduce((acc, o) => acc + Number(o.realizedPnl || 0), 0);
  slot.realizedPnlLama = Number((Number(slot.realizedPnlLama || 0) + pnlTpLama).toFixed(4));
  for (const oldTp of slot.tpOrders || []) { if (oldTp && oldTp.id && oldTp.status === 'open') { try { await client.cancelOrder(oldTp.id, slot.symbol); oldTp.status = 'canceled'; } catch (e) { pushLog(exId, `SLOT ${slot.slotId} Gagal cancel TP lama (${oldTp.id}): ${e.message}`); } } }
  const sisaQty = Math.max(0, Number(slot.jumlahTerbeli || 0) - (slot.tpOrders || []).reduce((acc, o) => acc + Number(o.filledQty || 0), 0));
  const qtyBasis = sisaQty > 0 ? sisaQty : Number(slot.jumlahTerbeli || 0);
  if (qtyBasis <= 0 || Number(slot.hargaBeli || 0) <= 0) throw new Error('Data hargaBeli / jumlahTerbeli slot tidak valid');
  const res = await pasangTPBertingkatUntukSlot(client, exId, slot, slot.symbol, Number(slot.hargaBeli), qtyBasis);
  slot.tpOrders = res.tpTercatat; slot.tpGagal = res.tpGagal; simpanSlotsPerBursa(slotsPerBursa);
  pushLog(exId, `SLOT ${slot.slotId} Pasang TP ulang ${slot.symbol} -> tpGagal=${slot.tpGagal}`); return slot;
}
async function jualManualSlot(exIdRaw, slotIdRaw, reasonLabel) {
  const exId = String(exIdRaw || '').toLowerCase(); const slotId = Number(slotIdRaw);
  const client = clients.get(exId); const list = slotsPerBursa[exId] || []; const slot = list.find((s) => Number(s.slotId) === slotId);
  if (!client || !slot || slot.status !== 'aktif' || !slot.symbol) throw new Error('Slot tidak aktif atau tidak ditemukan');
  const symbol = slot.symbol;
  const filledSoFar = (slot.tpOrders || []).reduce((acc, o) => acc + Number(o.filledQty || 0), 0);
  const qtySisa = formatJumlah(client, symbol, Math.max(0, Number(slot.jumlahTerbeli || 0) - filledSoFar));
  let minAmount = 0; try { const mkt = client.market ? client.market(symbol) : null; minAmount = Number(mkt?.limits?.amount?.min ?? 0); } catch (_) {}
  if (qtySisa > 0 && minAmount > 0 && qtySisa < minAmount) throw new Error(`Qty sisa (${qtySisa}) di bawah minimum jual (${minAmount}); TP lama dipertahankan.`);
  for (const tp of slot.tpOrders || []) { if (tp.id && tp.status === 'open') { try { await client.cancelOrder(tp.id, symbol); tp.status = 'canceled'; } catch (_) {} } }
  let sellPrice = Number(hargaWS.get(`${exId}:${symbol}`) || slot.hargaBeli || 0); let realizedDelta = 0;
  const isSL = String(reasonLabel || '').toUpperCase().startsWith('SL');
  const historyType = isSL ? 'SL' : 'SELL';
  if (qtySisa > 0) {
    const orderSell = await client.createMarketSellOrder(symbol, qtySisa);
    const soldQty = Number(orderSell?.filled || qtySisa);
    sellPrice = Number(orderSell?.average || orderSell?.price || sellPrice);
    realizedDelta = (sellPrice - Number(slot.hargaBeli || 0)) * soldQty;
    catatHistoryEntry({ type: historyType, exchange: exId, pair: symbol, beliHarga: slot.hargaBeli, jualHold: reasonLabel || `JUAL MANUAL @ ${sellPrice}`, untungRugi: Number(realizedDelta.toFixed(2)), timestamp: Date.now() });
  } else {
    // FIX E: qty sisa 0 = posisi sudah habis via TP. Jangan catat history 0 yang menyesatkan, cukup kosongkan slot.
    pushLog(exId, `SLOT ${slotId} ${symbol} qty sisa 0 — sudah habis via TP, slot dikosongkan tanpa history 0.`);
  }
  const fresh = buatSlotKosong(slot.slotId, getOrderAmount()); Object.assign(slot, fresh); simpanSlotsPerBursa(slotsPerBursa); await cekSaldoUSDTBebas(client, exId);
  pushLog(exId, `SLOT ${slotId} JUAL ${symbol} selesai (${reasonLabel || 'MANUAL'}). Slot dibuka.`); return slot;
}
async function beliDanPasangTPUntukSlot(slot, exId, symbol, tMulai) {
  const client = clients.get(exId); const modal = getOrderAmount();
  await ensureMarketLoaded(client, symbol);
  const market = (() => { try { return client.market(symbol); } catch (_) { return null; } })();
  const minCost = market?.limits?.cost?.min ?? 0; const minAmount = market?.limits?.amount?.min ?? 0;
  if (minCost > 0 && modal < minCost) throw new Error(`Modal ${modal} USDT lebih kecil dari minCost ${minCost} USDT`);
  let hargaAcuan = hargaWS.get(`${exId}:${symbol}`);
  if (!hargaAcuan || hargaAcuan <= 0) { const ticker = await client.fetchTicker(symbol); hargaAcuan = ticker.ask || ticker.last || ticker.close; }
  if (!hargaAcuan || hargaAcuan <= 0) throw new Error('Harga acuan tidak valid');
  const estimasiJumlah = formatJumlah(client, symbol, modal / hargaAcuan);
  if (!estimasiJumlah || estimasiJumlah <= 0) throw new Error('Jumlah beli setelah pembulatan tidak valid');
  if (minAmount > 0 && estimasiJumlah < minAmount) throw new Error(`Jumlah ${estimasiJumlah} lebih kecil dari minAmount ${minAmount}`);
  pushLog(exId, `SLOT ${slot.slotId} BELI ${symbol} | Modal: ${modal} USDT | Est. Qty: ${estimasiJumlah}`);
  const order = await client.createMarketBuyOrder(symbol, estimasiJumlah);
  const durasiDetik = Number(((Date.now() - tMulai) / 1000).toFixed(2));
  let orderFinal = order;
  if (order?.id && (!order.filled || order.filled <= 0)) { await new Promise((r) => setTimeout(r, 250)); try { orderFinal = await client.fetchOrder(order.id, symbol); } catch (_) {} }
  const jumlahTerbeli = formatJumlah(client, symbol, orderFinal?.filled > 0 ? orderFinal.filled : orderFinal?.amount > 0 ? orderFinal.amount : estimasiJumlah);
  const hargaBeli = orderFinal?.average > 0 ? orderFinal.average : orderFinal?.price > 0 ? orderFinal.price : hargaAcuan;
  if (!jumlahTerbeli || jumlahTerbeli <= 0 || !hargaBeli || hargaBeli <= 0) throw new Error('Data fill order tidak valid');
  pushLog(exId, `SLOT ${slot.slotId} Sukses BELI ${symbol} @ ${hargaBeli} | Qty: ${jumlahTerbeli} | ${durasiDetik}s`);
  const tpRes = await pasangTPBertingkatUntukSlot(client, exId, slot, symbol, hargaBeli, jumlahTerbeli);
  slot.status = 'aktif'; slot.symbol = symbol; slot.hargaBeli = hargaBeli; slot.jumlahTerbeli = jumlahTerbeli; slot.modalUSDT = modal; slot.tpOrders = tpRes.tpTercatat; slot.realizedPnlLama = 0; slot.tpGagal = tpRes.tpGagal; slot.waktuBeli = new Date().toISOString(); slot.kecepatanDetik = durasiDetik;
  simpanSlotsPerBursa(slotsPerBursa);
  totalBuysCounter += 1; simpanCounterTotalBuys(totalBuysCounter);
  catatHistoryEntry({ type: 'BELI', exchange: exId, pair: symbol, beliHarga: hargaBeli, jualHold: slot.tpGagal ? 'SLOT AKTIF - TP GAGAL' : 'HOLD', untungRugi: 0, kecepatanDetik: durasiDetik, timestamp: Date.now() });
  const t = getTrading();
  kirimTelegram(`🟢 BELI SPOT [${exId.toUpperCase()}] [SLOT ${slot.slotId}/${SLOTS_PER_EXCHANGE}]\nKoin: ${symbol}\nHarga: ${hargaBeli}\nModal: ${modal} USDT\nJumlah: ${jumlahTerbeli}\nKecepatan: ${durasiDetik}s\nTP: ${t.tp1Pct}% / ${t.tp2Pct}% / ${t.tp3Pct}% | SL: ${t.slEnabled ? t.slPct + '%' : 'OFF'}`);
}
async function evaluasiStatusSlotAktif() {
  if (sedangCekSlot) return; sedangCekSlot = true;
  try {
    for (const exId of EXCHANGES) {
      if (!isExchangeEnabled(exId)) continue;
      const client = clients.get(exId); const list = slotsPerBursa[exId] || [];
      // FIX D: tanpa API, cek TP/SL privat tidak bisa jalan — slot tetap ditampilkan, tapi tidak dievaluasi privat
      if (!getApiForExchange(exId).hasKey && list.some((s) => s.status === 'aktif')) { pushLog(exId, 'ON tapi API belum diisi — cek TP/SL privat OFF, feed publik ON. Isi API untuk aktifkan order privat.'); }
      for (const slot of list) {
        if (!getApiForExchange(exId).hasKey) continue;
        if (slot.status !== 'aktif' || !slot.symbol) continue;
        const t = getTrading();
        if (t.slEnabled) {
          try {
            let curPx = Number(hargaWS.get(`${exId}:${slot.symbol}`) || 0);
            if (!curPx || curPx <= 0) { try { const tk = await client.fetchTicker(slot.symbol); curPx = Number(tk?.last ?? tk?.close ?? 0); if (curPx) hargaWS.set(`${exId}:${slot.symbol}`, curPx); } catch (_) {} }
            const slPrice = Number(slot.hargaBeli) * (1 + Number(t.slPct) / 100);
            if (curPx > 0 && curPx <= slPrice) {
              pushLog(exId, `SLOT ${slot.slotId} ${slot.symbol} KENA SL @ ${curPx} (SL ${t.slPct}% -> ${slPrice.toFixed(6)}) - JUAL MARKET`);
              try { await jualManualSlot(exId, slot.slotId, `SL ${t.slPct}% @ ${curPx}`); } catch (e) { pushLog(exId, `SLOT ${slot.slotId} Gagal eksekusi SL: ${e.message}`); }
              continue;
            }
          } catch (_) {}
        }
        if (!Array.isArray(slot.tpOrders) || slot.tpOrders.length === 0) { slot.tpGagal = true; simpanSlotsPerBursa(slotsPerBursa); pushLog(exId, `SLOT ${slot.slotId} ${slot.symbol} tpOrders kosong (tpGagal=true) -> slot tetap AKTIF.`); continue; }
        let semuaSelesai = true; let adaGagalTP = Boolean(slot.tpGagal);
        for (const tp of slot.tpOrders) {
          if (!tp.id) { adaGagalTP = true; semuaSelesai = false; continue; }
          if (tp.status === 'closed' || tp.status === 'canceled') continue;
          try {
            const info = await client.fetchOrder(tp.id, slot.symbol);
            const st = (info?.status || '').toLowerCase(); const filled = Number(info?.filled ?? tp.filledQty ?? 0); const avgSell = Number(info?.average ?? info?.price ?? tp.harga ?? 0);
            if (filled > (tp.filledQty || 0)) {
              const deltaQty = filled - (tp.filledQty || 0); const sellPx = avgSell > 0 ? avgSell : tp.harga; const pnlDelta = (sellPx - slot.hargaBeli) * deltaQty;
              tp.filledQty = filled; tp.realizedPnl = Number(((tp.realizedPnl || 0) + pnlDelta).toFixed(4));
              catatHistoryEntry({ type: 'TP', exchange: exId, pair: slot.symbol, beliHarga: slot.hargaBeli, jualHold: `${tp.label} @ ${sellPx}`, untungRugi: Number(pnlDelta.toFixed(2)), timestamp: Date.now() });
            }
            if (st === 'closed' || st === 'filled') tp.status = 'closed';
            else if (st === 'canceled' || st === 'cancelled' || st === 'expired' || st === 'rejected') { tp.status = 'canceled'; adaGagalTP = true; }
            else semuaSelesai = false;
          } catch (_) { semuaSelesai = false; }
        }
        slot.tpGagal = adaGagalTP; simpanSlotsPerBursa(slotsPerBursa);
        if (semuaSelesai && !adaGagalTP) {
          const koinSelesai = slot.symbol; const noSlot = slot.slotId; const pnlTpBaru = slot.tpOrders.reduce((acc, o) => acc + Number(o.realizedPnl || 0), 0); const totalSlotPnl = Number(slot.realizedPnlLama || 0) + pnlTpBaru;
          const freshSlot = buatSlotKosong(noSlot, getOrderAmount()); Object.assign(slot, freshSlot); simpanSlotsPerBursa(slotsPerBursa);
          pushLog(exId, `SLOT ${noSlot} SELESAI ${koinSelesai} (PnL: ${totalSlotPnl >= 0 ? '+' : ''}${totalSlotPnl.toFixed(2)} USDT). Slot dibuka.`);
        } else if (semuaSelesai && adaGagalTP) { pushLog(exId, `SLOT ${slot.slotId} ${slot.symbol} ada TP gagal/canceled -> slot tetap AKTIF (tpGagal=true).`); }
      }
    }
  } catch (e) { pushLog('CEK-SLOT', `Error: ${e.message}`); } finally { sedangCekSlot = false; }
}
function ambilDaftarSpotUSDT(markets) {
  const hasil = new Set();
  for (const [symbol, market] of Object.entries(markets || {})) { if (market && market.spot === true && market.active !== false && symbol.endsWith('/USDT')) hasil.add(symbol); }
  return hasil;
}
async function prosesKandidatSpot(exId, symbol, tMulai) {
  if (!isExchangeEnabled(exId)) return;
  const dedupKey = `${exId}:${symbol}`;
  if (udahDibeli.has(dedupKey) || sedangDiproses.has(dedupKey)) return;
  sedangDiproses.add(dedupKey);
  try {
    // FIX D: ON tapi API belum diisi -> jangan coba beli privat, beri log jelas
    if (!getApiForExchange(exId).hasKey) { pushLog(exId, `ON tapi API belum diisi — ORDER PRIVAT OFF, SKIP beli ${symbol}. Isi API Key/Secret dulu di kartu ${exId.toUpperCase()}. Feed publik tetap jalan.`); return; }
    const slotKosong = cariSlotKosongBursa(exId);
    if (!slotKosong) { tambahPending(exId, symbol); pushLog(exId, `Listing ${symbol} masuk ANTRIAN — 2/2 slot ${exId.toUpperCase()} aktif. Akan di-retry otomatis saat slot kosong.`); return; }
    hapusPending(exId, symbol);
    if (caIds.some(isValidCaEntry) && !cocokDenganCa(symbol, caIds)) { pushLog(exId, `FILTER CA = FILTER SIMBOL SAJA: simbol ${symbol} tidak cocok, SKIP`); return; }
    if (devFilterEnabled && devIds100.some((x) => x && x.trim().length > 0)) { const devOk = await cekWalletDevCocok(symbol, devIds100); if (!devOk) { pushLog(exId, `DEV filter tidak cocok untuk ${symbol}, SKIP`); return; } }
    pushLog(exId, `Kandidat ${symbol} lolos trigger -> Slot ${slotKosong.slotId} (${hitungSlotAktifBursa(exId)}/${SLOTS_PER_EXCHANGE} aktif)`);
    subscribeWS(exId, symbol);
    const lolos = await cekFilterPoolKedua(symbol); if (!lolos) return;
    const slotTarget = cariSlotKosongBursa(exId); if (!slotTarget) { pushLog(exId, `${symbol} batal beli karena slot terisi proses paralel.`); return; }
    const client = clients.get(exId); const saldoBebas = await cekSaldoUSDTBebas(client, exId); const modal = getOrderAmount();
    if (saldoBebas < modal) { pushLog(exId, `Saldo USDT bebas (${saldoBebas.toFixed(2)}) < ${modal} USDT untuk Slot ${slotTarget.slotId}. Standby.`); return; }
    await beliDanPasangTPUntukSlot(slotTarget, exId, symbol, tMulai);
    udahDibeli.add(dedupKey); simpanSudahDibeli(udahDibeli);
    pushLog(exId, `${symbol} masuk Slot ${slotTarget.slotId} & tercatat beli 1x. SL: ${getTrading().slEnabled ? 'ON' : 'OFF'}.`);
  } catch (e) { pushLog(exId, `Gagal proses ${symbol}: ${e.message}`); kirimTelegram(`🔴 GAGAL BELI SPOT [${exId.toUpperCase()}]\nKoin: ${symbol}\nError: ${e.message}`); }
  finally { sedangDiproses.delete(dedupKey); }
}
function formatUptime(ms) { const totalMin = Math.floor(Math.max(0, ms) / 60000); const jam = Math.floor(totalMin / 60); const menit = totalMin % 60; return `${jam}j ${String(menit).padStart(2, '0')}m`; }
function bangunStatePayload() {
  const startOfToday = new Date(); startOfToday.setHours(0, 0, 0, 0); const todayMs = startOfToday.getTime();
  let totalPnl = 0, rewardToday = 0;
  // FIX C: totalBuys dari counter persisten, bukan dari history yang di-slice(-500)
  const totalBuys = totalBuysCounter;
  for (const h of historyList) { const val = Number(h.untungRugi || 0); if (h.type === 'BELI') { /* totalBuys dari counter */ } else if (['TP','SL','SELL'].includes(h.type)) { totalPnl += val; if (Number(h.timestamp || 0) >= todayMs) rewardToday += val; } }
  totalPnl = Number(totalPnl.toFixed(2)); rewardToday = Number(rewardToday.toFixed(2));
  const tpEntries = historyList.filter((h) => ['TP','SL','SELL'].includes(h.type)); const lastTpEntry = tpEntries.length > 0 ? tpEntries[tpEntries.length - 1] : null;
  const rewardLast = lastTpEntry ? Number(lastTpEntry.untungRugi || 0) : 0; const rewardLastPair = lastTpEntry ? lastTpEntry.pair : '-';
  if (pnlHistorySeries.length === 0 || pnlHistorySeries[pnlHistorySeries.length - 1] !== totalPnl) { pnlHistorySeries.push(totalPnl); if (pnlHistorySeries.length > 60) pnlHistorySeries.shift(); }
  let freeUsdtTotal = 0;
  const exchangesPayload = EXCHANGES.map((exId) => {
    const freeUsdt = Number((saldoFreePerEx.get(exId) || 0).toFixed(2)); freeUsdtTotal += freeUsdt;
    const exPnl = Number(historyList.filter((item) => ['TP','SL','SELL'].includes(item.type) && String(item.exchange || '').toLowerCase() === exId).reduce((acc, item) => acc + Number(item.untungRugi || 0), 0).toFixed(2));
    const apiInfo = getApiForExchange(exId);
    const exIndex = EXCHANGES.indexOf(exId);
    const slotsFormatted = (slotsPerBursa[exId] || []).map((sl, sIdx) => {
      const orderNo = sIdx + 1;
      const orderGlobal = exIndex * SLOTS_PER_EXCHANGE + sIdx + 1;
      if (sl.status !== 'aktif' || !sl.symbol) return { empty: true, status: 'SCANNING', orderNo, orderGlobal, tpGagal: false };
      const hargaLive = Number(hargaWS.get(`${exId}:${sl.symbol}`) || 0) || null;
      const pnlLive = hargaLive ? Number(((hargaLive - Number(sl.hargaBeli || 0)) * Number(sl.jumlahTerbeli || 0)).toFixed(2)) : null;
      const pnlLivePct = hargaLive && Number(sl.hargaBeli) > 0 ? Number((((hargaLive - Number(sl.hargaBeli)) / Number(sl.hargaBeli)) * 100).toFixed(2)) : null;
      return { symbol: sl.symbol, hargaBeli: sl.hargaBeli, hargaLive, pnlLive, pnlLivePct, jumlahTerbeli: sl.jumlahTerbeli, modal: `${sl.modalUSDT || getOrderAmount()} USDT`, modalUSDT: Number(sl.modalUSDT || getOrderAmount()), holdSince: sl.waktuBeli, holdDuration: 'HOLD', status: sl.tpGagal ? 'SLOT AKTIF - TP GAGAL' : 'HOLD', tpGagal: Boolean(sl.tpGagal), orderNo, orderGlobal, blunder: cekBlunderUntukKoin(sl.symbol) };
    });
    return { name: exId.toUpperCase(), freeUsdt, totalPnl: exPnl, uptime: formatUptime(Date.now() - startedAt), slots: slotsFormatted, enabled: isExchangeEnabled(exId), hasApiKey: apiInfo.hasKey, apiFromDashboard: apiInfo.fromDashboard, connected: apiInfo.hasKey, maskedKey: apiInfo.maskedKey, privateOrder: isExchangeEnabled(exId) && apiInfo.hasKey, apiNote: !isExchangeEnabled(exId) ? 'OFF — polling & order privat OFF' : !apiInfo.hasKey ? 'ON tapi API belum diisi — ORDER PRIVAT OFF, feed publik ON' : 'ON — order privat aktif' };
  });
  const activeSlots = hitungTotalSlotAktif();
  const speeds = historyList.filter((x) => x.type === 'BELI').map((x) => Number(x.kecepatanDetik)).filter((n) => Number.isFinite(n) && n > 0);
  const avgSpeedSec = speeds.length > 0 ? Number((speeds.reduce((a, b) => a + b, 0) / speeds.length).toFixed(2)) : null;
  const prices = [
    { symbol: 'BTC/USDT', price: hargaWS.get('binance:BTC/USDT') ?? hargaWS.get('okx:BTC/USDT') ?? '-', exchange: 'BINANCE' },
    { symbol: 'ETH/USDT', price: hargaWS.get('binance:ETH/USDT') ?? hargaWS.get('bybit:ETH/USDT') ?? '-', exchange: 'BINANCE' },
    { symbol: 'SOL/USDT', price: hargaWS.get('binance:SOL/USDT') ?? hargaWS.get('okx:SOL/USDT') ?? '-', exchange: 'BINANCE' },
  ];
  return {
    ok: true, mode: 'LIVE', bot: 'BOT SNIPER 6', version: 6, serverTime: Date.now(),
    header: { freeUsdtTotal: Number(freeUsdtTotal.toFixed(2)), activeSlots, maxSlots: MAX_SLOT, totalBuys, totalBuysPersistent: totalBuys, totalHold: activeSlots, holdPositions: activeSlots, avgSpeedSec, pnlTotal: totalPnl, uptime: formatUptime(Date.now() - startedAt) },
    reward: { total: totalPnl, today: rewardToday, last: rewardLast, lastPair: rewardLastPair },
    trading: getTrading(),
    instance: { id: INSTANCE_ID, dataDir: DATA_DIR, model: '1 instance = 1 komunitas' },
    apiStatus: EXCHANGES.reduce((acc, exId) => { const a = getApiForExchange(exId); const enabled = isExchangeEnabled(exId); acc[exId] = { enabled, hasKey: a.hasKey, fromDashboard: a.fromDashboard, privateOrder: enabled && a.hasKey, publicFeed: true, note: !enabled ? 'OFF — polling & order privat OFF' : !a.hasKey ? 'ON tapi API belum diisi — ORDER PRIVAT OFF, feed publik ON' : 'ON — order privat aktif' }; return acc; }, {}),
    exchangeEnabled: { ...sniperCfg.exchangeEnabled },
    blunderSpider: bangunDataBlunderSpider(), caIds, devIds: devIds100, prices, exchanges: exchangesPayload,
    candles: candleSeries.map(({ o, h, l, c }) => ({ o, h, l, c })), pnlHistory: [...pnlHistorySeries],
    history: historyList.map((item) => ({ type: item.type, exchange: item.exchange, pair: item.pair, beliHarga: item.beliHarga, jualHold: item.jualHold, untungRugi: item.untungRugi, kecepatanDetik: item.kecepatanDetik, timestamp: item.timestamp })),
    logs: [...logsBuffer],
  };
}
function isAllowedOrigin(origin, hostHeader) {
  if (!origin || origin === 'null') return true;
  try {
    const parsedOrigin = new URL(origin); const originHost = parsedOrigin.hostname.toLowerCase();
    if (hostHeader) { const serverHostname = String(hostHeader).split(':')[0].toLowerCase(); if (serverHostname && originHost === serverHostname) return true; }
    if (originHost === 'localhost' || originHost === '127.0.0.1' || originHost === '::1') return true;
    if (originHost.startsWith('192.168.') || originHost.startsWith('10.')) return true;
    const octets = originHost.split('.').map(Number);
    if (octets.length === 4 && octets[0] === 172 && octets[1] >= 16 && octets[1] <= 31) return true;
    return false;
  } catch (_) { return false; }
}
function mulaiHttpServer() {
  const server = http.createServer((req, res) => {
    const urlPath = (req.url || '/').split('?')[0];
    const origin = req.headers.origin || ''; const hostHeader = req.headers.host || '';
    if (isAllowedOrigin(origin, hostHeader)) res.setHeader('Access-Control-Allow-Origin', origin && origin !== 'null' ? origin : '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS'); res.setHeader('Access-Control-Allow-Headers', 'Content-Type, x-api-token');
    if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }
    if (req.method === 'GET' && urlPath === '/') {
      if (fs.existsSync(FILE_INDEX_HTML)) { const html = fs.readFileSync(FILE_INDEX_HTML, 'utf8'); res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); res.end(html); return; }
      // FIX F: file dashboard hilang — kembalikan HTML jelas, bukan 404 JSON kosong
      res.writeHead(500, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end('<!DOCTYPE html><html><head><meta charset=utf-8><title>BOT SNIPER 6 — Dashboard tidak ditemukan</title></head><body style="font-family:monospace;background:#05070d;color:#eef4ff;padding:24px"><h2>BOT SNIPER 6 — index.html tidak ditemukan di server</h2><p>File index.html tidak ada di folder yang sama dengan robot.js. Copy file index.html final ke folder ini lalu refresh.</p><p>API tetap jalan di <code>/api/state</code>.</p></body></html>');
      return;
    }
    if (req.method === 'GET' && urlPath === '/api/state') {
      const providedToken = String(req.headers['x-api-token'] || '');
      if (API_TOKEN && providedToken !== API_TOKEN) { res.writeHead(401, { 'Content-Type': 'application/json; charset=utf-8' }); res.end(JSON.stringify({ ok: false, error: 'Unauthorized: invalid x-api-token' })); return; }
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' }); res.end(JSON.stringify(bangunStatePayload())); return;
    }
    if (req.method === 'POST' && urlPath === '/api/config') {
      const providedToken = String(req.headers['x-api-token'] || '');
      if (API_TOKEN && providedToken !== API_TOKEN) { res.writeHead(401, { 'Content-Type': 'application/json; charset=utf-8' }); res.end(JSON.stringify({ ok: false, error: 'Unauthorized: invalid x-api-token' })); return; }
      let body = ''; req.on('data', (chunk) => { body += chunk.toString('utf8'); });
      req.on('end', async () => {
        try {
          const payload = body ? JSON.parse(body) : {};
          if (Array.isArray(payload.caIds)) { caIds = simpanCaIds(payload.caIds); pushLog('SNIPER-CA', `Tersimpan ${caIds.length} CA ID via /api/config.`); }
          if (Array.isArray(payload.devIds)) { devIds100 = simpanDevIds100(payload.devIds); pushLog('SNIPER-DEV', `Tersimpan ${devIds100.filter((x) => x.length > 0).length}/100 Wallet Dev ID.`); }
          if (typeof payload.devFilterEnabled === 'boolean') { devFilterEnabled = payload.devFilterEnabled; sniperCfg.devFilterEnabled = devFilterEnabled; simpanSniperConfig(sniperCfg); pushLog('SNIPER-DEV', `DEV Filter diset ke ${devFilterEnabled ? 'ON' : 'OFF'}.`); }
          if (payload.resetUdahDibeli === true) resetSudahDibeli();
          // retryTp/manualSell dipindah ke akhir (lihat bawah) agar tidak blokir trading/api
          if (payload.trading && typeof payload.trading === 'object') {
            // FIX F: jangan diam-diam ubah 0/kosong jadi 30. Tolak dengan pesan jelas.
            if (payload.trading.orderAmountUSDT !== undefined) {
              const _o = Number(payload.trading.orderAmountUSDT);
              if (!Number.isFinite(_o) || _o < 1) throw new Error('Order per Slot harus >= 1 USDT. Isi angka yang valid, jangan 0 / kosong.');
            }
            sniperCfg.trading = normalizeTrading({ ...getTrading(), ...payload.trading });
            simpanSniperConfig(sniperCfg);
            const nt = getTrading();
            pushLog('TRADING', `Config disimpan: Order ${nt.orderAmountUSDT} USDT | TP ${nt.tp1Pct}%/${nt.tp2Pct}%/${nt.tp3Pct}% | SL ${nt.slEnabled ? nt.slPct + '%' : 'OFF'}`);
          }
          if (payload.apiKeys && typeof payload.apiKeys === 'object') {
            for (const exId of EXCHANGES) {
              if (payload.apiKeys[exId]) {
                const incoming = payload.apiKeys[exId];
                const cur = sniperCfg.apiKeys[exId] || { key: '', secret: '', passphrase: '', hasKey: false };
                const nextKey = incoming.key !== undefined ? String(incoming.key || '').trim() : cur.key;
                const nextSecret = incoming.secret !== undefined ? String(incoming.secret || '').trim() : cur.secret;
                const nextPass = incoming.passphrase !== undefined ? String(incoming.passphrase || '').trim() : cur.passphrase;
                sniperCfg.apiKeys[exId] = { key: nextKey, secret: nextSecret, passphrase: nextPass, hasKey: Boolean(nextKey && nextSecret) };
              }
            }
            simpanSniperConfig(sniperCfg); rebuildClients();
            pushLog('API', 'API Keys per bursa disimpan dari dashboard, client di-rebuild.');
          }
          if (payload.exchangeEnabled && typeof payload.exchangeEnabled === 'object') {
            for (const exId of EXCHANGES) if (typeof payload.exchangeEnabled[exId] === 'boolean') sniperCfg.exchangeEnabled[exId] = payload.exchangeEnabled[exId];
            simpanSniperConfig(sniperCfg);
            pushLog('API', `Exchange ON/OFF disimpan: ${JSON.stringify(sniperCfg.exchangeEnabled)}`);
          }
          if (payload.toggleExchange && typeof payload.toggleExchange === 'object') {
            const exId = String(payload.toggleExchange.exchange || '').toLowerCase();
            if (EXCHANGES.includes(exId)) { sniperCfg.exchangeEnabled[exId] = payload.toggleExchange.enabled !== false; simpanSniperConfig(sniperCfg); pushLog(exId, `Exchange ${sniperCfg.exchangeEnabled[exId] ? 'ON' : 'OFF'} via dashboard.`); }
          }
                    // FIX: aksi slot di akhir, setelah semua config tersimpan. Kalau gagal, kembalikan error aksi itu saja, config tetap tersimpan.
          if (payload.retryTp && typeof payload.retryTp === 'object') { try { await pasangTPUlangSlot(payload.retryTp.exchange, payload.retryTp.slotId); } catch (e) { res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' }); res.end(JSON.stringify({ ok: false, error: `Gagal pasang TP ulang: ${e.message}`, trading: getTrading(), apiStatus: getApiKeysMasked(), exchangeEnabled: sniperCfg.exchangeEnabled })); return; } }
          if (payload.manualSell && typeof payload.manualSell === 'object') { try { await jualManualSlot(payload.manualSell.exchange, payload.manualSell.slotId); } catch (e) { res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' }); res.end(JSON.stringify({ ok: false, error: `Gagal jual manual: ${e.message}`, trading: getTrading(), apiStatus: getApiKeysMasked(), exchangeEnabled: sniperCfg.exchangeEnabled })); return; } }
res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
          // FIX A: JANGAN pernah kirim secret / passphrase mentah balik ke browser. Hanya status masked.
          res.end(JSON.stringify({ ok: true, caIds, devIds: devIds100, devFilterEnabled, trading: getTrading(), apiKeys: getApiKeysMasked(), exchangeEnabled: sniperCfg.exchangeEnabled }));
        } catch (err) { res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' }); res.end(JSON.stringify({ ok: false, error: err.message })); }
      });
      return;
    }
    res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' }); res.end(JSON.stringify({ ok: false, error: 'Not found' }));
  });
  server.listen(HTTP_PORT, () => {
    pushLog('HTTP', `BOT SNIPER 6 Server aktif di http://localhost:${HTTP_PORT}`);
    if (!API_TOKEN) pushLog('SECURITY', 'WARNING: API_TOKEN kosong, /api/config terbuka');
  });
}
async function main() {
  pushLog('SYSTEM', `=== BOT SNIPER 6 - SPOT SNIPER (5 BURSA x 2 SLOT = 10 SLOT) | INSTANCE: ${INSTANCE_ID} | DATA_DIR: ${DATA_DIR} ===`);
  pushLog('SYSTEM', 'Model: 1 instance = 1 komunitas. Tiap komunitas isi API CEX sendiri di dashboard instance-nya. API_TOKEN per instance, jangan campur.');
  const t = getTrading();
  pushLog('CONFIG', `Bursa: ${EXCHANGES.map((e) => e.toUpperCase()).join(', ')} | Slots: ${MAX_SLOT} | Order: ${t.orderAmountUSDT} USDT | TP: ${t.tp1Pct}% / ${t.tp2Pct}% / ${t.tp3Pct}% | SL: ${t.slEnabled ? t.slPct + '%' : 'OFF'}`);
  pushLog('SLOT', `Status awal: ${ringkasanSlot()}`);
  mulaiHttpServer(); nyalainSemuaWS(); await pollTickerEmpatBursaLain(); setInterval(pollTickerEmpatBursaLain, TICKER_POLL_MS);
  for (const exId of EXCHANGES) {
    if (!isExchangeEnabled(exId)) { pushLog(exId, 'Exchange OFF - skip load market awal.'); continue; }
    try { const markets = await clients.get(exId).loadMarkets(); marketSpotLamaPerEx.set(exId, ambilDaftarSpotUSDT(markets)); await cekSaldoUSDTBebas(clients.get(exId), exId, { logOnError: true }); pushLog(exId, `Tercatat ${marketSpotLamaPerEx.get(exId).size} pair Spot USDT existing.`); }
    catch (e) { pushLog(exId, `Gagal memuat market Spot awal: ${e.message}`); }
  }
  setInterval(pollSemuaSaldoBerkala, SALDO_POLL_MS); await evaluasiStatusSlotAktif(); setInterval(evaluasiStatusSlotAktif, CEK_SLOT_MS);
  const loopPolling = async () => {
    if (sedangPolling) return; sedangPolling = true;
    try {
      for (const exId of EXCHANGES) {
        if (!isExchangeEnabled(exId)) continue;
        try { const pending = pendingCandidates.get(exId) ? [...pendingCandidates.get(exId)] : []; for (const symP of pending) { if (udahDibeli.has(`${exId}:${symP}`)) { hapusPending(exId, symP); continue; } if (!cariSlotKosongBursa(exId)) break; hapusPending(exId, symP); const tP = Date.now(); setImmediate(() => prosesKandidatSpot(exId, symP, tP)); await new Promise((r) => setTimeout(r, 200)); } } catch (_) {}
        try {
          const markets = await clients.get(exId).loadMarkets(true);
          const spotSekarang = ambilDaftarSpotUSDT(markets); const marketLama = marketSpotLamaPerEx.get(exId) || new Set();
          for (const symbol of spotSekarang) {
            if (marketLama.has(symbol)) continue; marketLama.add(symbol); terakhirAdaListing = Date.now();
            const dedupKey = `${exId}:${symbol}`; if (udahDibeli.has(dedupKey)) { pushLog(exId, `SKIP ${symbol} sudah pernah dibeli sebelumnya.`); continue; }
            const tMulai = Date.now(); setImmediate(() => prosesKandidatSpot(exId, symbol, tMulai));
          }
          marketSpotLamaPerEx.set(exId, marketLama);
        } catch (eEx) { pushLog(exId, `Polling error: ${eEx.message}`); }
        await new Promise((r) => setTimeout(r, 250));
      }
    } catch (e) { pushLog('POLLING', `Error: ${e.message}`); }
    finally { sedangPolling = false; const jeda = Date.now() - terakhirAdaListing > 10 * 60 * 1000 ? 15000 : MARKET_POLL_MS; setTimeout(loopPolling, jeda); }
  };
  loopPolling();
}
module.exports = { EXCHANGES, getApiKeysMasked, muatCaIds, simpanCaIds, muatDevIds100, simpanDevIds100, muatSniperConfig, simpanSniperConfig, bukaSniperWalletDevLewatId, bangunDataBlunderSpider, bangunStatePayload, getTrading };
main();
