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
const STARTUP_FIRST_SIGNAL = process.env.STARTUP_FIRST_SIGNAL !== 'false';
const AUTO_SIGNAL_EVERY_10M = process.env.AUTO_SIGNAL_EVERY_10M !== 'false';
const ENABLE_CHART_IMAGE = process.env.ENABLE_CHART_IMAGE !== 'false';
const PORT = Number(process.env.PORT) || 0;

const DEFAULT_CHANNEL_INVITE =
  'https://whatsapp.com/channel/0029VbE5wnE59PwTtjd1dm1l';
const CHANNEL_INVITE_LINK = (
  process.env.CHANNEL_INVITE_LINK ||
  DEFAULT_CHANNEL_INVITE
).trim();
const CHANNEL_JID_ENV = (process.env.CHANNEL_JID || '').trim();

const SCAN_INTERVAL = Number(process.env.SCAN_INTERVAL) || 600000;
const SIGNAL_COOLDOWN_MS =
  Number(process.env.SIGNAL_COOLDOWN_MS) || 10 * 60 * 1000;
const COUNTDOWN_EDIT_INTERVAL_MS =
  Number(process.env.COUNTDOWN_EDIT_INTERVAL_MS) || 60 * 1000;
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

const mongo = new MongoClient(MONGODB_URI);
await mongo.connect();

const db = mongo.db('NOVA_SIGNALS');

const authCollection = db.collection('whatsapp_auth');
const settingsCollection = db.collection('settings');
const signalsCollection = db.collection('signals');

await signalsCollection.createIndex({ key: 1 }, { unique: true });
await signalsCollection.createIndex({ market: 1, symbol: 1, timeframe: 1, createdAt: -1 });

if (FORCE_RESET_AUTH) {
  await authCollection.deleteMany({});
  console.log('AUTH CLEARED VIA RESET_AUTH=true');
}

console.log('NOVA SIGNALS DATABASE CONNECTED');

const serialize = value => JSON.stringify(value, BufferJSON.replacer);
const deserialize = value => JSON.parse(value, BufferJSON.reviver);

async function useMongoAuthState() {
  const credsDoc = await authCollection.findOne({ _id: 'creds' });
  const creds = credsDoc ? deserialize(credsDoc.data) : initAuthCreds();

  const keys = {
    async get(type, ids) {
      const result = {};
      if (!ids.length) return result;

      const docs = await authCollection.find({
        _id: { $in: ids.map(id => `${type}-${id}`) }
      }).toArray();

      for (const doc of docs) {
        const id = doc._id.substring(type.length + 1);
        result[id] = deserialize(doc.data);
      }

      if (type === 'app-state-sync-key') {
        for (const id of Object.keys(result)) {
          result[id] = proto.Message.AppStateSyncKeyData.fromObject(result[id]);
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
                update: { $set: { data: serialize(value) } },
                upsert: true
              }
            });
          } else {
            operations.push({ deleteOne: { filter: { _id: key } } });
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

function extractChannelInviteCode(input) {
  const match = input?.match(/whatsapp\.com\/channel\/([A-Za-z0-9_-]+)/);
  return match ? match[1] : null;
}

async function getChannel() {
  const doc = await settingsCollection.findOne({ _id: 'main' });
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
    if (!jid) return null;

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

async function getCandles(market, symbol, timeframe) {
  const base = market === 'SPOT'
    ? 'https://data-api.binance.vision/api/v3/klines'
    : 'https://fapi.binance.com/fapi/v1/klines';

  const url = new URL(base);
  url.searchParams.set('symbol', symbol);
  url.searchParams.set('interval', timeframe);
  url.searchParams.set('limit', '150');

  const response = await fetch(url, { signal: AbortSignal.timeout(12000) });
  if (!response.ok) throw new Error(`Binance HTTP ${response.status}`);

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

function calculateEMA(values, period) {
  const multiplier = 2 / (period + 1);
  let result = values[0];
  for (const value of values.slice(1)) {
    result = value * multiplier + result * (1 - multiplier);
  }
  return result;
}

function calculateRSI(values, period = 14) {
  let gains = 0;
  let losses = 0;
  for (let i = values.length - period; i < values.length; i++) {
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
  return recent.reduce((a, b) => a + b, 0) / recent.length;
}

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

  if (ema20 > ema50 && current.close > ema20 && rsi >= 52 && rsi <= 72) {
    side = 'BUY';
    score = 75;
    if (rsi >= 55 && rsi <= 67) score += 5;
    if (current.close > ema50) score += 5;
  }

  if (ema20 < ema50 && current.close < ema20 && rsi <= 48 && rsi >= 28) {
    side = 'SELL';
    score = 75;
    if (rsi >= 33 && rsi <= 45) score += 5;
    if (current.close < ema50) score += 5;
  }

  if (side === 'WAIT') {
    const bullishBias = ema20 >= ema50 ? 1 : -1;
    side = bullishBias > 0 ? 'BUY' : 'SELL';
    score = Math.max(50, Math.min(74, Math.round(100 - Math.abs(rsi - 50) * 1.4)));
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

function formatPrice(value) {
  const num = Number(value);
  if (!Number.isFinite(num)) return String(value);
  if (num >= 1000) return num.toFixed(2);
  if (num >= 1) return num.toFixed(4);
  return num.toPrecision(6).replace(/\.?0+$/, '');
}

function formatPct(diff, entry) {
  if (!entry) return '0.00%';
  const pct = (diff / entry) * 100;
  const sign = pct >= 0 ? '+' : '';
  return `${sign}${pct.toFixed(2)}%`;
}

function formatRemaining(ms) {
  const totalSec = Math.max(0, Math.ceil(ms / 1000));
  const mins = Math.floor(totalSec / 60);
  const secs = totalSec % 60;
  if (totalSec === 0) return 'READY NOW';
  return `${mins}m ${String(secs).padStart(2, '0')}s`;
}

function createSignalMessage(data) {
  const { market, symbol, timeframe, signal, publishedAt, tag } = data;
  const isBuy = signal.side === 'BUY';
  const direction = isBuy ? 1 : -1;

  const sideText = isBuy ? '🟢 *BUY (LONG)*' : '🔴 *SELL (SHORT)*';
  const badge = tag ? `  \`${tag}\`` : '';

  const entry = signal.price;
  const risk = Math.max(signal.atr * 1.5, entry * 0.004);

  const sl = entry - direction * risk;
  const tp1 = entry + direction * risk;
  const tp2 = entry + direction * risk * 2;
  const tp3 = entry + direction * risk * 3;

  const sentTime = new Date(publishedAt || Date.now()).toLocaleString('en-GB', {
    timeZone: 'Asia/Colombo',
    hour12: true,
    hour: '2-digit',
    minute: '2-digit'
  });

  return [
    `⚡ *NOVA SIGNALS*  \`PRO\`${badge}`,
    '────────────────────',
    `${sideText}  •  *${symbol}*`,
    `\`${market}\`  •  \`${timeframe}\`  •  *${sentTime} LK*`,
    '',
    `🎯 *Entry:* \`${formatPrice(entry)}\``,
    `🛑 *SL:* \`${formatPrice(sl)}\`  _(${formatPct(sl - entry, entry)})_`,
    `✅ *TP1:* \`${formatPrice(tp1)}\`  _(${formatPct(tp1 - entry, entry)})_`,
    `✅ *TP2:* \`${formatPrice(tp2)}\`  _(${formatPct(tp2 - entry, entry)})_`,
    `✅ *TP3:* \`${formatPrice(tp3)}\`  _(${formatPct(tp3 - entry, entry)})_`,
    '',
    `📈 *Score:* \`${signal.score}/100\`  •  *RSI:* \`${signal.rsi.toFixed(1)}\`  •  *R:R:* \`1:1.5\``,
    '',
    '⚠️ _TA alert only — manage your own risk._',
    '────────────────────',
    '✦ *Dev Sasiya* • _NOVA SIGNALS_'
  ].join('\n');
}

function createCountdownMessage(remainingMs, lastPairLabel) {
  const ready = remainingMs <= 0;
  return [
    ready ? '✅ *NOVA SIGNALS — SLOT OPEN*' : '⏳ *NOVA SIGNALS — NEXT SIGNAL TIMER*',
    `• *Last Pair:* ${lastPairLabel || 'N/A'}`,
    `• *Countdown:* \`${formatRemaining(remainingMs)}\``,
    `• *Interval:* 1 signal per ${(SIGNAL_COOLDOWN_MS / 60000).toFixed(0)}m`,
    '✦ *Dev Sasiya*'
  ].join('\n');
}

async function buildLiveChartBuffer(candles, meta) {
  const recent = candles.slice(-40);
  const labels = recent.map(c =>
    new Date(c.time).toLocaleTimeString('en-GB', {
      timeZone: 'Asia/Colombo',
      hour: '2-digit',
      minute: '2-digit'
    })
  );

  const closes = recent.map(c => c.close);
  const ema20Series = [];
  const ema50Series = [];

  let e20 = closes[0];
  let e50 = closes[0];
  for (const v of closes) {
    e20 = v * (2 / 21) + e20 * (1 - 2 / 21);
    e50 = v * (2 / 51) + e50 * (1 - 2 / 51);
    ema20Series.push(Number(e20.toFixed(6)));
    ema50Series.push(Number(e50.toFixed(6)));
  }

  const config = {
    type: 'line',
    data: {
      labels,
      datasets: [
        {
          label: `${meta.symbol} (${meta.timeframe})`,
          data: closes,
          borderColor: meta.side === 'BUY' ? '#00e676' : '#ff5252',
          borderWidth: 2.5,
          pointRadius: 0,
          fill: false
        },
        {
          label: 'EMA 20',
          data: ema20Series,
          borderColor: '#29b6f6',
          borderWidth: 1.5,
          pointRadius: 0,
          fill: false
        },
        {
          label: 'EMA 50',
          data: ema50Series,
          borderColor: '#ffb300',
          borderWidth: 1.5,
          pointRadius: 0,
          fill: false
        }
      ]
    },
    options: {
      plugins: {
        title: {
          display: true,
          text: `NOVA SIGNALS • ${meta.symbol} ${meta.side} • Dev Sasiya`,
          color: '#ffffff'
        },
        legend: { labels: { color: '#cfd8dc' } }
      },
      scales: {
        x: { ticks: { color: '#90a4ae', maxTicksLimit: 8 } },
        y: { ticks: { color: '#90a4ae' } }
      }
    }
  };

  const res = await fetch('https://quickchart.io/chart', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      backgroundColor: '#0b0f19',
      width: 900,
      height: 500,
      format: 'png',
      chart: config
    }),
    signal: AbortSignal.timeout(12000)
  });

  if (!res.ok) throw new Error(`Chart HTTP ${res.status}`);
  return Buffer.from(await res.arrayBuffer());
}

let sock;
let lastSignalSentAt = 0;
let lastPairLabel = '';
let bootSignalSent = false;
let countdownMsgKey = null;
let countdownTimer = null;
let countdownEditFailedCount = 0;

function stopCountdownTimer() {
  if (countdownTimer) {
    clearInterval(countdownTimer);
    countdownTimer = null;
  }
}

async function sendOrEditCountdown(channelJid, unlockAt, forceNew = false) {
  if (!waConnected || !sock?.user || !channelJid) return;
  const remaining = unlockAt - Date.now();
  const text = createCountdownMessage(remaining, lastPairLabel);

  if (countdownMsgKey && !forceNew && countdownEditFailedCount < 2) {
    try {
      await sock.sendMessage(channelJid, {
        text,
        edit: countdownMsgKey
      });
      return;
    } catch {
      countdownEditFailedCount += 1;
    }
  }

  try {
    const sent = await sock.sendMessage(channelJid, { text });
    countdownMsgKey = sent?.key || null;
    countdownEditFailedCount = 0;
  } catch (error) {
    console.error('COUNTDOWN MSG ERROR:', error.message);
  }
}

function startSeparateCountdown(channelJid, publishedAt) {
  stopCountdownTimer();
  countdownMsgKey = null;
  countdownEditFailedCount = 0;

  const unlockAt = publishedAt + SIGNAL_COOLDOWN_MS;
  sendOrEditCountdown(channelJid, unlockAt, true);

  countdownTimer = setInterval(async () => {
    const remaining = unlockAt - Date.now();
    await sendOrEditCountdown(channelJid, unlockAt, false);
    if (remaining <= 0) {
      stopCountdownTimer();
    }
  }, COUNTDOWN_EDIT_INTERVAL_MS);
}

async function publishSignal(market, symbol, timeframe, signal, candles, options = {}) {
  const { bypassDedup = false, tag = '' } = options;
  const channel = await ensureChannelConfigured(sock);

  if (!channel) {
    if (!channelWarningLogged) {
      channelWarningLogged = true;
      console.log('Channel not configured. Send .channel <invite_link> to owner chat.');
    }
    return false;
  }

  channelWarningLogged = false;

  const now = Date.now();
  if (!bypassDedup && now - lastSignalSentAt < SIGNAL_COOLDOWN_MS) {
    return false;
  }

  const key = bypassDedup
    ? [market, symbol, timeframe, signal.side, tag || 'AUTO', now].join(':')
    : [market, symbol, timeframe, signal.side, signal.candleTime].join(':');

  if (!bypassDedup) {
    try {
      await signalsCollection.insertOne({
        key,
        market,
        symbol,
        timeframe,
        side: signal.side,
        entry: signal.price,
        score: signal.score,
        createdAt: new Date(now)
      });
    } catch (error) {
      if (error.code === 11000) return false;
      throw error;
    }
  }

  const payload = {
    market,
    symbol,
    timeframe,
    signal,
    publishedAt: now,
    tag
  };

  const caption = createSignalMessage(payload);

  try {
    if (ENABLE_CHART_IMAGE && Array.isArray(candles) && candles.length >= 10) {
      try {
        const chartBuffer = await buildLiveChartBuffer(candles, {
          symbol,
          timeframe,
          side: signal.side
        });
        await sock.sendMessage(channel, {
          image: chartBuffer,
          caption
        });
      } catch (chartErr) {
        console.error('CHART FALLBACK TO TEXT:', chartErr.message);
        await sock.sendMessage(channel, { text: caption });
      }
    } else {
      await sock.sendMessage(channel, { text: caption });
    }

    lastSignalSentAt = now;
    lastPairLabel = `${market}:${symbol}:${timeframe}:${signal.side}`;
    bootSignalSent = true;
    console.log('SIGNAL PUBLISHED:', key);

    startSeparateCountdown(channel, now);
    return true;
  } catch (error) {
    if (!bypassDedup) {
      await signalsCollection.deleteOne({ key });
    }
    throw error;
  }
}

async function logStatusSnapshot() {
  const channel = await getChannel();
  const remaining = Math.max(0, lastSignalSentAt + SIGNAL_COOLDOWN_MS - Date.now());
  console.log(
    `STATUS | WA:${waConnected ? 'ONLINE' : 'OFFLINE'} | Scanner:${SCAN_INTERVAL / 1000}s | Cooldown:${(SIGNAL_COOLDOWN_MS / 60000).toFixed(0)}m | NextSlot:${formatRemaining(remaining)} | Channel:${channel || 'NOT_SET'}`
  );
}

let scanning = false;
let scannerTimer = null;

async function scanMarkets() {
  if (scanning || !sock?.user) return;
  scanning = true;

  try {
    const isFirstBootScan = STARTUP_FIRST_SIGNAL && !bootSignalSent;
    const cooldownReady = Date.now() - lastSignalSentAt >= SIGNAL_COOLDOWN_MS;
    const allowAutoSignal = isFirstBootScan || (AUTO_SIGNAL_EVERY_10M && cooldownReady);

    let bestCandidate = null;
    let bestFallback = null;

    for (const market of MARKETS) {
      for (const symbol of SYMBOLS) {
        for (const timeframe of TIMEFRAMES) {
          try {
            const candles = await getCandles(market, symbol, timeframe);
            const signal = analyze(candles);
            if (!signal) continue;

            if (signal.score >= MIN_SCORE) {
              if (!bestCandidate || signal.score > bestCandidate.signal.score) {
                bestCandidate = { market, symbol, timeframe, signal, candles };
              }
            }

            if (!bestFallback || signal.score > bestFallback.signal.score) {
              bestFallback = { market, symbol, timeframe, signal, candles };
            }
          } catch (error) {
            console.error(`SCAN ERROR ${market} ${symbol} ${timeframe}:`, error.message);
          }
        }
      }
    }

    if (cooldownReady || isFirstBootScan) {
      const target = bestCandidate || (allowAutoSignal ? bestFallback : null);

      if (!target) {
        console.log('SKIP SIGNAL: No candles/candidates returned in this scan.');
      } else {
        const sent = await publishSignal(
          target.market,
          target.symbol,
          target.timeframe,
          target.signal,
          target.candles,
          {
            bypassDedup: isFirstBootScan || AUTO_SIGNAL_EVERY_10M,
            tag: isFirstBootScan ? 'BOOT' : (bestCandidate ? '' : '10M')
          }
        );

        if (!sent) {
          console.log('SKIP SIGNAL: publishSignal returned false (check channel/cooldown).');
        }
      }
    }

    await logStatusSnapshot();
  } finally {
    scanning = false;
  }
}

function startScanner() {
  if (scannerTimer) return;
  console.log(`NOVA SCANNER STARTED: ${SCAN_INTERVAL / 1000}s (${MARKETS.join(' + ')})`);
  scanMarkets();
  scannerTimer = setInterval(scanMarkets, SCAN_INTERVAL);
}

async function handleMessage(message) {
  if (!message.message) return;

  const jid = message.key.remoteJid;
  if (!jid?.endsWith('@s.whatsapp.net')) return;

  const actorJid = message.key.fromMe ? sock?.user?.id : (message.key.participant || jid);
  const sender = (actorJid || '').split('@')[0].split(':')[0];
  if (sender !== OWNER_NUMBER) return;

  const body = (
    message.message.conversation ||
    message.message.extendedTextMessage?.text ||
    ''
  ).trim();

  if (body.startsWith('.channel ')) {
    const invite = body.split(/\s+/)[1];
    const code = extractChannelInviteCode(invite);

    if (!code) {
      await sock.sendMessage(jid, { text: 'Invalid channel invite link.' });
      return;
    }

    try {
      const metadata = await sock.newsletterMetadata('invite', code);
      const channelJid = metadata?.id || metadata?.thread_metadata?.id;
      if (!channelJid) throw new Error('Channel not found.');

      try {
        await sock.newsletterFollow(channelJid);
      } catch (followErr) {
        console.error('NEWSLETTER FOLLOW WARNING:', followErr.message);
      }

      await saveChannel(channelJid, metadata?.name || 'NOVA SIGNALS');
      channelWarningLogged = false;

      await sock.sendMessage(jid, {
        text:
          '✅ *NOVA SIGNALS CHANNEL ADDED!*\n\n' +
          '• *Channel:* ' + (metadata?.name || 'WhatsApp Channel') + '\n' +
          '• *ID:* `' + channelJid + '`\n\n' +
          '✦ *Dev Sasiya*'
      });

      console.log('CHANNEL ADDED:', channelJid);
    } catch (error) {
      await sock.sendMessage(jid, { text: `Channel error: ${error.message}` });
    }
  }
}

let reconnecting = false;
let authResetDone = false;
let lastQr = '';
const retryCounterCache = new Map();

async function connectWhatsApp() {
  const { state, saveCreds } = await useMongoAuthState();
  const { version } = await fetchLatestBaileysVersion();

  const currentSock = makeWASocket({
    version,
    auth: state,
    logger,
    browser: ['NOVA SIGNALS', 'Chrome', '1.0.0'],
    syncFullHistory: false,
    markOnlineOnConnect: false,
    retryRequestDelayMs: 250,
    maxMsgRetryCount: 3,
    msgRetryCounterCache: {
      get: key => retryCounterCache.get(key),
      set: (key, val) => {
        if (retryCounterCache.size > 500) {
          const oldestKey = retryCounterCache.keys().next().value;
          retryCounterCache.delete(oldestKey);
        }
        retryCounterCache.set(key, val);
      },
      del: key => retryCounterCache.delete(key),
      flushAll: () => retryCounterCache.clear()
    },
    getMessage: async () => undefined
  });

  sock = currentSock;
  currentSock.ev.on('creds.update', saveCreds);

  currentSock.ev.on('messages.upsert', async ({ messages }) => {
    for (const message of messages) {
      try {
        await handleMessage(message);
      } catch (error) {
        console.error('MESSAGE ERROR:', error.message);
      }
    }
  });

  currentSock.ev.on('connection.update', async update => {
    const { connection, lastDisconnect, qr } = update;

    if (qr && qr !== lastQr) {
      lastQr = qr;
      console.log('\n================================');
      console.log('NOVA SIGNALS QR (SCAN IN WHATSAPP)');
      console.log('================================');
      qrcode.generate(qr, { small: true });
      console.log('QR_RAW:', qr);
      console.log('================================\n');
    }

    if (connection === 'open') {
      waConnected = true;
      lastQr = '';
      authResetDone = false;
      console.log('================================');
      console.log('NOVA SIGNALS CONNECTED');
      console.log('WHATSAPP: ONLINE');
      console.log('================================');

      await ensureChannelConfigured(currentSock);
      reconnecting = false;
      startScanner();
    }

    if (connection === 'close') {
      waConnected = false;
      stopCountdownTimer();
      const code = lastDisconnect?.error?.output?.statusCode;

      if (code === DisconnectReason.loggedOut) {
        if (!authResetDone) {
          authResetDone = true;
          console.log('WHATSAPP LOGGED OUT. CLEARING AUTH FOR NEW QR...');
          await authCollection.deleteMany({});
          setTimeout(() => {
            connectWhatsApp().catch(error => {
              console.error('QR RECONNECT ERROR:', error.message);
            });
          }, 2000);
          return;
        }
        console.log('WHATSAPP LOGGED OUT AGAIN. STOPPING AUTO-RESET.');
        return;
      }

      if (!reconnecting) {
        reconnecting = true;
        console.log('WHATSAPP DISCONNECTED. RECONNECTING...');
        setTimeout(() => {
          reconnecting = false;
          connectWhatsApp().catch(error => {
            console.error('RECONNECT ERROR:', error.message);
          });
        }, 5000);
      }
    }
  });
}

console.log('Starting NOVA SIGNALS...');
await connectWhatsApp();
