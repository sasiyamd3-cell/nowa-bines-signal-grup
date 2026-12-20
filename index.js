import http from 'node:http';
import makeWASocket, {
  DisconnectReason,
  fetchLatestBaileysVersion,
  initAuthCreds,
  BufferJSON,
  proto
} from '@whiskeysockets/baileys';

import { MongoClient } from 'mongodb';
import pino from 'pino';
import qrcode from 'qrcode-terminal';

const logger = pino({ level: 'silent' });

const MONGODB_URI = (
  process.env.MONGODB_URI ||
  process.env.MONGO_URI ||
  ''
).trim();
const OWNER_NUMBER = (process.env.OWNER_NUMBER || '').replace(/\D/g, '');
const FORCE_RESET_AUTH = process.env.RESET_AUTH === 'true';
const ENABLE_FUTURES = process.env.ENABLE_FUTURES === 'true';
const PORT = Number(process.env.PORT) || 0;

const DEFAULT_CHANNEL_INVITE =
  'https://whatsapp.com/channel/0029VbE5wnE59PwTtjd1dm1l';
const CHANNEL_INVITE_LINK = (
  process.env.CHANNEL_INVITE_LINK ||
  DEFAULT_CHANNEL_INVITE
).trim();
const CHANNEL_JID_ENV = (process.env.CHANNEL_JID || '').trim();

const SCAN_INTERVAL = Number(process.env.SCAN_INTERVAL) || 600000;
const MIN_SCORE = 75;
const MARKETS = ENABLE_FUTURES ? ['SPOT', 'FUTURES'] : ['SPOT'];

const SYMBOLS = [
  'BTCUSDT',
  'ETHUSDT',
  'BNBUSDT',
  'SOLUSDT',
  'XRPUSDT',
  'DOGEUSDT'
];

const TIMEFRAMES = [
  '5m',
  '15m',
  '1h',
  '4h',
  '1d'
];

// =====================================
// PROCESS GUARDS (SIGNAL / RETRY CRASHES)
// =====================================

process.on('uncaughtException', err => {
  const msg = err?.message || '';
  if (
    msg.includes('bad-request') ||
    err?.data === 400 ||
    err?.name === 'MessageCounterError' ||
    msg.includes('Key used already')
  ) {
    console.error('IGNORED SIGNAL/RETRY ERROR:', msg);
    return;
  }
  console.error('UNCAUGHT EXCEPTION:', err);
});

process.on('unhandledRejection', err => {
  const msg = err?.message || String(err || '');
  if (msg.includes('bad-request') || err?.data === 400) {
    console.error('IGNORED UNHANDLED REJECTION:', msg);
    return;
  }
  console.error('UNHANDLED REJECTION:', msg);
});

const missingEnv = [];
if (!MONGODB_URI) missingEnv.push('MONGODB_URI (or MONGO_URI)');
if (!OWNER_NUMBER) missingEnv.push('OWNER_NUMBER');

if (missingEnv.length) {
  throw new Error(`Missing ENV: ${missingEnv.join(', ')}`);
}

// =====================================
// LIGHTWEIGHT HEALTH SERVER
// =====================================

let waConnected = false;

if (PORT > 0) {
  const server = http.createServer((req, res) => {
    if (req.url === '/health' || req.url === '/') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        service: 'NOVA_SIGNALS',
        status: 'ok',
        whatsapp: waConnected ? 'online' : 'connecting',
        markets: MARKETS
      }));
      return;
    }

    res.writeHead(404);
    res.end('Not Found');
  });

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`HTTP HEALTH SERVER LISTENING ON PORT ${PORT}`);
  });
}

// =====================================
// DATABASE
// =====================================

const mongo = new MongoClient(MONGODB_URI);
await mongo.connect();

const db = mongo.db('NOVA_SIGNALS');

const authCollection = db.collection('whatsapp_auth');
const settingsCollection = db.collection('settings');
const signalsCollection = db.collection('signals');

await signalsCollection.createIndex(
  { key: 1 },
  { unique: true }
);

if (FORCE_RESET_AUTH) {
  await authCollection.deleteMany({});
  console.log('AUTH CLEARED VIA RESET_AUTH=true');
}

console.log('NOVA SIGNALS DATABASE CONNECTED');

// =====================================
// MONGODB WHATSAPP AUTH STORAGE
// =====================================

const serialize = value =>
  JSON.stringify(value, BufferJSON.replacer);

const deserialize = value =>
  JSON.parse(value, BufferJSON.reviver);

async function useMongoAuthState() {
  const credsDoc = await authCollection.findOne({
    _id: 'creds'
  });

  const creds = credsDoc
    ? deserialize(credsDoc.data)
    : initAuthCreds();

  const keys = {
    async get(type, ids) {
      const result = {};

      if (!ids.length) return result;

      const docs = await authCollection.find({
        _id: {
          $in: ids.map(id => `${type}-${id}`)
        }
      }).toArray();

      for (const doc of docs) {
        const id = doc._id.substring(type.length + 1);
        result[id] = deserialize(doc.data);
      }

      if (type === 'app-state-sync-key') {
        for (const id of Object.keys(result)) {
          result[id] =
            proto.Message.AppStateSyncKeyData.fromObject(
              result[id]
            );
        }
      }

      return result;
    },

    async set(data) {
      const operations = [];

      for (const [type, entries] of Object.entries(data)) {
        for (const [id, value] of Object.entries(entries)) {
          const key = `${type}-${id}`;

          if (value) {
            operations.push({
              updateOne: {
                filter: { _id: key },
                update: {
                  $set: { data: serialize(value) }
                },
                upsert: true
              }
            });
          } else {
            operations.push({
              deleteOne: {
                filter: { _id: key }
              }
            });
          }
        }
      }

      if (operations.length) {
        await authCollection.bulkWrite(operations, { ordered: false });
      }
    }
  };

  return {
    state: { creds, keys },
    saveCreds: async () => {
      await authCollection.updateOne(
        { _id: 'creds' },
        { $set: { data: serialize(creds) } },
        { upsert: true }
      );
    }
  };
}

// =====================================
// CHANNEL SETTINGS
// =====================================

function extractChannelInviteCode(input) {
  const match = input?.match(/whatsapp\.com\/channel\/([A-Za-z0-9_-]+)/);
  return match ? match[1] : null;
}

async function getChannel() {
  const doc = await settingsCollection.findOne({
    _id: 'main'
  });

  return doc?.channelJid || null;
}

async function saveChannel(jid, name) {
  await settingsCollection.updateOne(
    { _id: 'main' },
    {
      $set: {
        channelJid: jid,
        channelName: name,
        updatedAt: new Date()
      }
    },
    { upsert: true }
  );
}

let channelWarningLogged = false;
let channelAutoLock = false;
let lastChannelAttempt = 0;

async function ensureChannelConfigured(client) {
  const existing = await getChannel();
  if (existing) return existing;

  if (CHANNEL_JID_ENV) {
    await saveChannel(CHANNEL_JID_ENV, 'NOVA SIGNALS');
    channelWarningLogged = false;
    console.log('CHANNEL SET FROM ENV JID:', CHANNEL_JID_ENV);
    return CHANNEL_JID_ENV;
  }

  const inviteCode = extractChannelInviteCode(CHANNEL_INVITE_LINK);
  if (!inviteCode) return null;

  const now = Date.now();
  if (channelAutoLock || now - lastChannelAttempt < 300000) {
    return null;
  }

  channelAutoLock = true;
  lastChannelAttempt = now;

  try {
    const metadata = await client.newsletterMetadata('invite', inviteCode);
    const jid = metadata?.id || metadata?.thread_metadata?.id;

    if (!jid) {
      console.error('AUTO CHANNEL ERROR: No channel ID in metadata.');
      return null;
    }

    try {
      await client.newsletterFollow(jid);
    } catch (followErr) {
      console.error('NEWSLETTER FOLLOW WARNING:', followErr.message);
    }

    await saveChannel(jid, metadata?.name || 'NOVA SIGNALS');
    channelWarningLogged = false;
    console.log('CHANNEL AUTO-CONFIGURED:', jid);
    return jid;
  } catch (error) {
    console.error('AUTO CHANNEL ERROR:', error.message);
    return null;
  } finally {
    channelAutoLock = false;
  }
}

// =====================================
// MARKET DATA
// =====================================

async function getCandles(market, symbol, timeframe) {
  const base = market === 'SPOT'
    ? 'https://data-api.binance.vision/api/v3/klines'
    : 'https://fapi.binance.com/fapi/v1/klines';

  const url = new URL(base);

  url.searchParams.set('symbol', symbol);
  url.searchParams.set('interval', timeframe);
  url.searchParams.set('limit', '150');

  const response = await fetch(url, {
    signal: AbortSignal.timeout(12000)
  });

  if (!response.ok) {
    throw new Error(`Binance HTTP ${response.status}`);
  }

  const data = await response.json();

  return data.slice(0, -1).map(k => ({
    time: Number(k[0]),
    open: Number(k[1]),
    high: Number(k[2]),
    low: Number(k[3]),
    close: Number(k[4]),
    volume: Number(k[5])
  }));
}

// =====================================
// INDICATORS
// =====================================

function calculateEMA(values, period) {
  const multiplier = 2 / (period + 1);

  let result = values[0];

  for (const value of values.slice(1)) {
    result =
      value * multiplier +
      result * (1 - multiplier);
  }

  return result;
}

function calculateRSI(values, period = 14) {
  let gains = 0;
  let losses = 0;

  for (
    let i = values.length - period;
    i < values.length;
    i++
  ) {
    const difference = values[i] - values[i - 1];

    if (difference > 0) gains += difference;
    else losses -= difference;
  }

  if (losses === 0) return 100;

  const rs = gains / Math.max(losses, 0.00000001);

  return 100 - 100 / (1 + rs);
}

function calculateATR(candles, period = 14) {
  const ranges = [];

  for (let i = 1; i < candles.length; i++) {
    const current = candles[i];
    const previous = candles[i - 1];

    ranges.push(Math.max(
      current.high - current.low,
      Math.abs(current.high - previous.close),
      Math.abs(current.low - previous.close)
    ));
  }

  const recent = ranges.slice(-period);

  return recent.reduce((a, b) => a + b, 0) /
    recent.length;
}

// =====================================
// SIGNAL ENGINE
// =====================================

function analyze(candles) {
  if (candles.length < 60) return null;

  const closes = candles.map(c => c.close);
  const current = candles.at(-1);

  const ema20 = calculateEMA(closes.slice(-100), 20);
  const ema50 = calculateEMA(closes.slice(-100), 50);

  const rsi = calculateRSI(closes);
  const atr = calculateATR(candles);

  let side = 'WAIT';
  let score = 0;

  if (
    ema20 > ema50 &&
    current.close > ema20 &&
    rsi >= 52 &&
    rsi <= 72
  ) {
    side = 'BUY';
    score = 75;

    if (rsi >= 55 && rsi <= 67) score += 5;
    if (current.close > ema50) score += 5;
  }

  if (
    ema20 < ema50 &&
    current.close < ema20 &&
    rsi <= 48 &&
    rsi >= 28
  ) {
    side = 'SELL';
    score = 75;

    if (rsi >= 33 && rsi <= 45) score += 5;
    if (current.close < ema50) score += 5;
  }

  return {
    side,
    score,
    price: current.close,
    rsi,
    atr,
    candleTime: current.time
  };
}

// =====================================
// MESSAGE FORMAT
// =====================================

function formatPrice(value) {
  const num = Number(value);
  if (!Number.isFinite(num)) return String(value);
  if (num >= 1000) return num.toFixed(2);
  if (num >= 1) return num.toFixed(4);
  return num.toPrecision(6).replace(/\.?0+$/, '');
}

function createSignalMessage(data) {
  const { market, symbol, timeframe, signal } = data;

  const isBuy = signal.side === 'BUY';
  const direction = isBuy ? 1 : -1;
  const sideBadge = isBuy ? '🟢 *BUY (LONG)*' : '🔴 *SELL (SHORT)*';

  const entry = signal.price;
  const risk = signal.atr * 1.5;

  const sl = entry - direction * risk;
  const tp1 = entry + direction * risk;
  const tp2 = entry + direction * risk * 2;
  const tp3 = entry + direction * risk * 3;

  const nowSriLanka = new Date().toLocaleString('en-GB', {
    timeZone: 'Asia/Colombo',
    hour12: true,
    month: 'short',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit'
  });

  return [
    '⚡ *NOVA SIGNALS*  `PRO`',
    '══════════════════════',
    `🪙 *Pair:* ${symbol}  \vert{}  *${market}*
