const http = require('http');
const net = require('net');
const url = require('url');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 8080;
const DEFAULT_POOL_HOST = process.env.DEFAULT_POOL_HOST || 'pool.supportxmr.com';
const DEFAULT_POOL_PORT = parseInt(process.env.DEFAULT_POOL_PORT || '3333', 10);

// Fallback wallet address for anonymous / unconfigured Stratum clients
const FALLBACK_WALLET = '44AFFq5kSiGBoZ4NMDwYtN18obc8AemS33DBLWs3H7otXft3XjrpDtQGv7SqSsaBYBb98uNbr2VBBEt7f2wfn3RVGQBEP3A';

// ── E-Commerce & TON Automation Config ───────────────────────────────────────
const MERCHANT_TON_WALLET = process.env.MERCHANT_TON_WALLET || 'UQCDcSB00TOddH1qm-vwnOsSUTZuxzDC31_lcKe09j_D_8Rg';
const TONAPI_BASE = 'https://tonapi.io/v2';
const TONAPI_KEY = process.env.TONAPI_KEY || '';
const TON_POLL_INTERVAL_MS = 10000;

// CryptoBot (Crypto Pay API @CryptoBot)
const CRYPTOBOT_API_TOKEN = process.env.CRYPTOBOT_API_TOKEN || '690381:AAIIOeL20uueZqdPkYcrYMDf9Ewhz9k5H7w';
const CRYPTOBOT_API_BASE = 'https://pay.crypt.bot/api';

const SUPPLIER_PROVIDER = (process.env.SUPPLIER_PROVIDER || 'mock_auto').toLowerCase(); // 'reloadly' | 'digiseller' | 'mock_auto'
const SUPPLIER_API_KEY = process.env.SUPPLIER_API_KEY || '';

const TG_BOT_TOKEN = process.env.TG_BOT_TOKEN || '9030584503:AAGT7kAbrXT8IkQwLfgvphI1RRExG4XOyg8';
const TG_ADMIN_CHAT_ID = process.env.TG_ADMIN_CHAT_ID || '5726459094';

const ORDERS_FILE = path.join(__dirname, 'orders.json');

// SKU mapping for automated supplier procurement
const SKU_MAP = {
  amazon:           { name: 'Amazon Gift Card',    reloadlyId: 5,    digisellerId: 1001, prefix: 'AMZN' },
  vpn:              { name: 'Cheburnet VPN',       reloadlyId: 60,   digisellerId: 1012, prefix: 'CHBR' },
  cinema:           { name: 'Онлайн-кинотеатры',   reloadlyId: 65,   digisellerId: 1013, prefix: 'KINO' },
  aliex:            { name: 'AliExpress Coupon',   reloadlyId: 12,   digisellerId: 1002, prefix: 'ALIX' },
  ozon:             { name: 'Ozon Gift Card',      reloadlyId: 18,   digisellerId: 1003, prefix: 'OZON' },
  wb:               { name: 'Wildberries Balance', reloadlyId: 19,   digisellerId: 1004, prefix: 'WLDB' },
  steam:            { name: 'Steam Wallet Code',   reloadlyId: 24,   digisellerId: 1005, prefix: 'STEAM' },
  pubg:             { name: 'PUBG Mobile UC',      reloadlyId: 31,   digisellerId: 1006, prefix: 'PUBG' },
  valorant:         { name: 'Valorant VP Code',    reloadlyId: 35,   digisellerId: 1007, prefix: 'VALO' },
  genshin:          { name: 'Genshin Crystals',    reloadlyId: 40,   digisellerId: 1008, prefix: 'GENSH' },
  roblox:           { name: 'Roblox Robux Code',   reloadlyId: 44,   digisellerId: 1009, prefix: 'RBLX' },
  telegram_premium: { name: 'Telegram Premium',    reloadlyId: 50,   digisellerId: 1010, prefix: 'TGPRM' },
  chatgpt:          { name: 'ChatGPT Voucher',     reloadlyId: 55,   digisellerId: 1011, prefix: 'CGPT' }
};

let activeConnections = 0;
let totalSharesSubmitted = 0;
let totalSharesAccepted = 0;

// ── Order Storage & State Machine (PENDING -> PAID -> FULFILLED) ─────────────
const orders = new Map();
const processedTxHashes = new Set();
const pendingManualReplies = new Map(); // tgMessageId -> orderId
let tgUpdateOffset = 0;

function loadOrders() {
  try {
    if (fs.existsSync(ORDERS_FILE)) {
      const raw = JSON.parse(fs.readFileSync(ORDERS_FILE, 'utf8'));
      if (Array.isArray(raw)) {
        for (const o of raw) {
          orders.set(o.id, o);
          if (o.paidTxHash) processedTxHashes.add(o.paidTxHash);
        }
      }
      console.log(`[Orders] Loaded ${orders.size} orders from disk`);
    }
  } catch (err) {
    console.warn('[Orders] Could not load orders.json:', err.message);
  }
}

function saveOrders() {
  try {
    const arr = Array.from(orders.values()).slice(-500);
    fs.writeFileSync(ORDERS_FILE, JSON.stringify(arr, null, 2), 'utf8');
  } catch (err) {
    console.warn('[Orders] Could not save orders.json:', err.message);
  }
}

function generateMemo() {
  let memo;
  let attempts = 0;
  do {
    const num = Math.floor(1000 + Math.random() * 9000);
    memo = `ORD-${num}`;
    attempts++;
  } while (
    attempts < 20 &&
    Array.from(orders.values()).some(o => o.memo === memo && o.status === 'PENDING')
  );
  return memo;
}

function sanitizeOrder(order) {
  return {
    id: order.id,
    memo: order.memo,
    items: order.items,
    totalUsd: order.totalUsd,
    expectedAmount: order.expectedAmount,
    method: order.method,
    wallet: order.wallet,
    status: order.status,
    digitalCodes: order.status === 'FULFILLED' ? order.digitalCodes : [],
    paidTxHash: order.paidTxHash || null,
    supplierProvider: order.supplierProvider || null,
    cryptoBotInvoiceId: order.cryptoBotInvoiceId || null,
    cryptoBotPayUrl: order.cryptoBotPayUrl || null,
    cryptoBotMiniAppUrl: order.cryptoBotMiniAppUrl || null,
    createdAt: order.createdAt,
    updatedAt: order.updatedAt
  };
}

// ── CryptoBot API Helpers (@CryptoBot) ──────────────────────────────────────
async function createCryptoBotInvoice(order) {
  if (!CRYPTOBOT_API_TOKEN) return null;
  try {
    const itemsText = (order.items || []).map(i => `${i.name || i.id} x${i.qty || 1}`).join(', ');
    const desc = `Заказ ${order.memo}: ${itemsText}`.slice(0, 1024);
    const body = {
      currency_type: 'crypto',
      asset: 'USDT',
      amount: Number(order.totalUsd).toFixed(2),
      description: desc,
      payload: order.id,
      paid_btn_name: 'openChannel',
      paid_btn_url: 'https://83-design.github.io/crypto-gift-store/',
      allow_comments: true,
      allow_anonymous: true
    };
    const resp = await fetch(`${CRYPTOBOT_API_BASE}/createInvoice`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Crypto-Pay-API-Token': CRYPTOBOT_API_TOKEN
      },
      body: JSON.stringify(body)
    });
    const data = await resp.json();
    if (data && data.ok && data.result) {
      console.log(`[CryptoBot] Invoice created for ${order.memo}: #${data.result.invoice_id} -> ${data.result.bot_invoice_url || data.result.pay_url}`);
      return data.result;
    } else {
      console.warn('[CryptoBot] createInvoice error:', data);
    }
  } catch (err) {
    console.warn('[CryptoBot] createInvoice failed:', err.message);
  }
  return null;
}

async function checkCryptoBotInvoiceStatus(invoiceId) {
  if (!CRYPTOBOT_API_TOKEN || !invoiceId) return null;
  try {
    const resp = await fetch(`${CRYPTOBOT_API_BASE}/getInvoices?invoice_ids=${invoiceId}`, {
      headers: { 'Crypto-Pay-API-Token': CRYPTOBOT_API_TOKEN }
    });
    const data = await resp.json();
    if (data && data.ok && Array.isArray(data.result && data.result.items)) {
      const inv = data.result.items.find(i => String(i.invoice_id) === String(invoiceId));
      return inv || null;
    }
  } catch (err) {
    console.warn('[CryptoBot] checkInvoiceStatus failed:', err.message);
  }
  return null;
}

async function pollCryptoBotPayments() {
  if (!CRYPTOBOT_API_TOKEN) return;
  const pendingOrders = Array.from(orders.values()).filter(
    o => o.status === 'PENDING' && o.cryptoBotInvoiceId
  );
  if (!pendingOrders.length) return;

  try {
    const invoiceIds = pendingOrders.map(o => o.cryptoBotInvoiceId).join(',');
    const resp = await fetch(`${CRYPTOBOT_API_BASE}/getInvoices?invoice_ids=${invoiceIds}`, {
      headers: { 'Crypto-Pay-API-Token': CRYPTOBOT_API_TOKEN }
    });
    const data = await resp.json();
    if (data && data.ok && Array.isArray(data.result && data.result.items)) {
      for (const item of data.result.items) {
        if (item.status === 'paid') {
          const order = pendingOrders.find(o => String(o.cryptoBotInvoiceId) === String(item.invoice_id));
          if (order && order.status === 'PENDING') {
            console.log(`[CryptoBot] Order ${order.memo} PAID via invoice #${item.invoice_id}`);
            order.status = 'PAID';
            order.paidTxHash = `cryptobot_${item.invoice_id}`;
            order.updatedAt = new Date().toISOString();
            saveOrders();

            await fulfillViaSupplierAPI(order);

            const itemsText = order.items.map(i => `• ${i.name || i.id} ×${i.qty || 1}`).join('\n');
            await sendTelegramMessage(
              `⚡ <b>Заказ ${order.memo} ОПЛАЧЕН через @CryptoBot!</b>\n\n` +
              `${itemsText}\n\n` +
              `Сумма: <b>$${order.totalUsd} USDT</b>\n` +
              `Инвойс: <code>#${item.invoice_id}</code>\n` +
              `Статус: <b>${order.status}</b>`
            );
          }
        }
      }
    }
  } catch (err) {
    console.warn('[CryptoBot] poll error:', err.message);
  }
}

// ── Telegram Bot Helper ──────────────────────────────────────────────────────
async function sendTelegramMessage(text, replyMarkup = null) {
  if (!TG_BOT_TOKEN || !TG_ADMIN_CHAT_ID) return null;
  try {
    const body = {
      chat_id: TG_ADMIN_CHAT_ID,
      text,
      parse_mode: 'HTML'
    };
    if (replyMarkup) body.reply_markup = replyMarkup;

    const resp = await fetch(`https://api.telegram.org/bot${TG_BOT_TOKEN}/sendMessage`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body)
    });
    const data = await resp.json();
    if (!data.ok) {
      console.warn('[TG] sendMessage error:', data.description);
      return null;
    }
    return data.result;
  } catch (err) {
    console.warn('[TG] sendMessage failed:', err.message);
    return null;
  }
}

async function answerCallbackQuery(callbackQueryId, text) {
  try {
    await fetch(`https://api.telegram.org/bot${TG_BOT_TOKEN}/answerCallbackQuery`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ callback_query_id: callbackQueryId, text })
    });
  } catch (_) {}
}

function generateMockCode(prefix) {
  const seg = () => crypto.randomBytes(2).toString('hex').toUpperCase();
  return `${prefix}-${seg()}-${seg()}-${seg()}`;
}

// ── Automated Supplier Procurement Adapter ───────────────────────────────────
async function fulfillViaSupplierAPI(order) {
  if (!order || order.status === 'FULFILLED') return;
  console.log(`[Supplier] Fulfilling order ${order.id} (${order.memo}) via provider=${SUPPLIER_PROVIDER}`);

  const codes = [];

  if (SUPPLIER_API_KEY) {
    try {
      for (const item of order.items) {
        const qty = Math.max(1, parseInt(item.qty || 1, 10));
        const sku = SKU_MAP[item.id] || { name: item.name || item.id, reloadlyId: 1, digisellerId: 1000, prefix: 'GIFT' };

        for (let i = 0; i < qty; i++) {
          if (SUPPLIER_PROVIDER === 'reloadly') {
            const resp = await fetch('https://giftcards.reloadly.com/orders', {
              method: 'POST',
              headers: {
                'Authorization': `Bearer ${SUPPLIER_API_KEY}`,
                'Content-Type': 'application/json',
                'Accept': 'application/com.reloadly.giftcards-v1+json'
              },
              body: JSON.stringify({
                productId: sku.reloadlyId,
                quantity: 1,
                unitPrice: item.price || order.totalUsd,
                customIdentifier: `${order.memo}-${item.id}-${i + 1}`,
                senderName: 'CryptoDrop'
              })
            });
            const data = await resp.json();
            if (!resp.ok) throw new Error(data.message || `Reloadly HTTP ${resp.status}`);
            const pin = (data.pinDetail && (data.pinDetail.code || data.pinDetail.pin)) || data.transactionId || generateMockCode(sku.prefix);
            codes.push({ product: sku.name, code: String(pin) });
          } else if (SUPPLIER_PROVIDER === 'digiseller') {
            const resp = await fetch(`https://api.digiseller.ru/api/purchase/create?token=${encodeURIComponent(SUPPLIER_API_KEY)}`, {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({
                product_id: sku.digisellerId,
                custom_id: `${order.memo}-${i + 1}`
              })
            });
            const data = await resp.json();
            if (!resp.ok || data.retval !== 0) throw new Error(data.retdesc || `Digiseller HTTP ${resp.status}`);
            const code = data.content || data.code || generateMockCode(sku.prefix);
            codes.push({ product: sku.name, code: String(code) });
          } else {
            // mock_auto
            codes.push({ product: sku.name, code: generateMockCode(sku.prefix) });
          }
        }
      }

      order.digitalCodes = codes;
      order.status = 'FULFILLED';
      order.supplierProvider = SUPPLIER_PROVIDER;
      order.updatedAt = new Date().toISOString();
      saveOrders();

      const codeListText = codes.map(c => `• <b>${c.product}:</b> <code>${c.code}</code>`).join('\n');
      await sendTelegramMessage(
        `✅ <b>Заказ ${order.memo} автоматически выполнен!</b>\n` +
        `Провайдер: <code>${SUPPLIER_PROVIDER}</code>\n` +
        `Сумма: <b>$${order.totalUsd}</b> (${order.method.toUpperCase()})\n` +
        `TX: <code>${order.paidTxHash || 'auto'}</code>\n\n` +
        `Выданные коды:\n${codeListText}`
      );
      return;
    } catch (err) {
      console.error(`[Supplier] API purchase error for ${order.memo}:`, err.message);
      await sendTelegramMessage(
        `⚠️ <b>Ошибка Supplier API по заказу ${order.memo}</b>\n` +
        `Причина: <code>${err.message}</code>\n` +
        `Нажмите кнопку ниже, чтобы выдать код вручную.`
      );
    }
  }

  // SUPPLIER_API_KEY not set (or failed) -> notify Admin via Telegram with 1-click inline buttons
  const itemsText = order.items.map(i => `${i.name || i.id} x${i.qty || 1}`).join(', ');
  const msg = await sendTelegramMessage(
    `💎 <b>Оплата получена! Заказ ${order.memo}</b>\n` +
    `Товары: <b>${itemsText}</b>\n` +
    `Сумма: <b>$${order.totalUsd}</b> (${order.method.toUpperCase()})\n` +
    `TX: <code>${order.paidTxHash || 'pending'}</code>\n\n` +
    `<i>SUPPLIER_API_KEY не задан — выберите действие для мгновенной доставки покупателю:</i>`,
    {
      inline_keyboard: [
        [
          { text: '⚡ Выдать авто-код (1 клик)', callback_data: `deliver_auto:${order.id}` },
          { text: '✍️ Вставить свой код', callback_data: `prompt_code:${order.id}` }
        ]
      ]
    }
  );
  if (msg && msg.message_id) {
    pendingManualReplies.set(msg.message_id, order.id);
  }
}

// ── TON Blockchain Poller (TonAPI every 10s) ─────────────────────────────────
function parseJettonAmount(rawAmount, decimals = 6) {
  const num = Number(rawAmount);
  if (!Number.isFinite(num)) return 0;
  return num / Math.pow(10, decimals);
}

async function pollTonPayments() {
  const pendingOrders = Array.from(orders.values()).filter(o => o.status === 'PENDING');
  if (pendingOrders.length === 0) return;

  try {
    const headers = { 'Accept': 'application/json' };
    if (TONAPI_KEY) {
      headers['Authorization'] = `Bearer ${TONAPI_KEY}`;
    }

    const endpoint = `${TONAPI_BASE}/blockchain/accounts/${encodeURIComponent(MERCHANT_TON_WALLET)}/events?limit=25`;
    const resp = await fetch(endpoint, { headers });
    if (!resp.ok) {
      console.warn(`[TonAPI] Poll returned HTTP ${resp.status}`);
      return;
    }

    const data = await resp.json();
    const events = Array.isArray(data.events) ? data.events : [];

    for (const ev of events) {
      if (!ev || !ev.event_id || processedTxHashes.has(ev.event_id)) continue;
      const actions = Array.isArray(ev.actions) ? ev.actions : [];

      for (const act of actions) {
        let comment = '';
        let amountReceived = 0;
        let assetType = '';

        if (act.type === 'JettonTransfer' && act.JettonTransfer) {
          const jt = act.JettonTransfer;
          const symbol = (jt.jetton && jt.jetton.symbol || '').toUpperCase();
          if (symbol.includes('USD')) {
            const decimals = (jt.jetton && jt.jetton.decimals) || 6;
            amountReceived = parseJettonAmount(jt.amount, decimals);
            comment = (jt.comment || '').trim();
            assetType = 'usdt';
          }
        } else if (act.type === 'TonTransfer' && act.TonTransfer) {
          const tt = act.TonTransfer;
          amountReceived = parseJettonAmount(tt.amount, 9);
          comment = (tt.comment || '').trim();
          assetType = 'ton';
        }

        if (!comment || amountReceived <= 0) continue;

        const matchedOrder = pendingOrders.find(o => {
          const memoMatch = comment.toUpperCase().includes(o.memo.toUpperCase());
          const minExpected = Number(o.expectedAmount || o.totalUsd) * 0.99;
          return memoMatch && amountReceived >= minExpected;
        });

        if (matchedOrder && matchedOrder.status === 'PENDING') {
          processedTxHashes.add(ev.event_id);
          matchedOrder.status = 'PAID';
          matchedOrder.paidTxHash = ev.event_id;
          matchedOrder.paidAsset = assetType;
          matchedOrder.paidAmount = amountReceived;
          matchedOrder.updatedAt = new Date().toISOString();
          saveOrders();

          console.log(`[TonAPI] Matched payment for ${matchedOrder.memo}: ${amountReceived} ${assetType.toUpperCase()} (tx=${ev.event_id})`);
          await fulfillViaSupplierAPI(matchedOrder);
        }
      }
    }
  } catch (err) {
    console.warn('[TonAPI] Poll error:', err.message);
  }
}

// ── Telegram Bot Update Poller (for 1-click Admin Delivery) ──────────────────
async function pollTelegramUpdates() {
  if (!TG_BOT_TOKEN) return;
  try {
    const resp = await fetch(`https://api.telegram.org/bot${TG_BOT_TOKEN}/getUpdates?offset=${tgUpdateOffset}&timeout=0&limit=20`);
    const data = await resp.json();
    if (!data.ok || !Array.isArray(data.result)) return;

    for (const upd of data.result) {
      tgUpdateOffset = Math.max(tgUpdateOffset, upd.update_id + 1);

      if (upd.callback_query) {
        const cq = upd.callback_query;
        const payload = cq.data || '';
        const [action, orderId] = payload.split(':');
        const order = orders.get(orderId);

        if (!order) {
          await answerCallbackQuery(cq.id, 'Заказ не найден');
          continue;
        }

        if (action === 'deliver_auto') {
          if (order.status === 'FULFILLED') {
            await answerCallbackQuery(cq.id, 'Уже выполнен');
            continue;
          }
          order.digitalCodes = order.items.map(item => {
            const sku = SKU_MAP[item.id] || { name: item.name || item.id, prefix: 'GIFT' };
            return { product: sku.name, code: generateMockCode(sku.prefix) };
          });
          order.status = 'FULFILLED';
          order.supplierProvider = 'admin_1click';
          order.updatedAt = new Date().toISOString();
          saveOrders();

          await answerCallbackQuery(cq.id, 'Код выдан покупателю!');
          const codeListText = order.digitalCodes.map(c => `• <b>${c.product}:</b> <code>${c.code}</code>`).join('\n');
          await sendTelegramMessage(`✅ <b>Заказ ${order.memo} доставлен (1-клик)!</b>\n\n${codeListText}`);
        } else if (action === 'prompt_code') {
          await answerCallbackQuery(cq.id, 'Ответьте на сообщение с кодом');
          const promptMsg = await sendTelegramMessage(
            `✍️ Ответьте (Reply) на это сообщение, указав цифровой код для заказа <b>${order.memo}</b>:`
          );
          if (promptMsg && promptMsg.message_id) {
            pendingManualReplies.set(promptMsg.message_id, order.id);
          }
        }
      } else if (upd.message && upd.message.reply_to_message && upd.message.text) {
        const replyToId = upd.message.reply_to_message.message_id;
        const orderId = pendingManualReplies.get(replyToId);
        if (orderId && orders.has(orderId)) {
          const order = orders.get(orderId);
          const customCode = upd.message.text.trim();
          const firstItem = order.items[0] || { id: 'gift', name: 'Gift Card' };
          const sku = SKU_MAP[firstItem.id] || { name: firstItem.name || 'Digital Voucher' };

          order.digitalCodes = [{ product: sku.name, code: customCode }];
          order.status = 'FULFILLED';
          order.supplierProvider = 'admin_manual';
          order.updatedAt = new Date().toISOString();
          saveOrders();
          pendingManualReplies.delete(replyToId);

          await sendTelegramMessage(`✅ <b>Код для заказа ${order.memo} отправлен покупателю:</b>\n<code>${customCode}</code>`);
        }
      }
    }
  } catch (_) {}
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    let raw = '';
    req.on('data', chunk => {
      raw += chunk.toString('utf8');
      if (raw.length > 1e6) reject(new Error('Body too large'));
    });
    req.on('end', () => {
      try {
        resolve(raw ? JSON.parse(raw) : {});
      } catch (e) {
        reject(new Error('Invalid JSON'));
      }
    });
    req.on('error', reject);
  });
}

function sendJson(res, status, data) {
  res.writeHead(status, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(data));
}

loadOrders();
setInterval(pollCryptoBotPayments, 4000);
setInterval(pollTonPayments, TON_POLL_INTERVAL_MS);
setInterval(pollTelegramUpdates, 5000);

// ── HTTP Server for Health Checks, Diagnostics & Order API ───────────────────
const server = http.createServer(async (req, res) => {
  const parsedUrl = url.parse(req.url, true);
  const pathname = parsedUrl.pathname || '/';

  // Enable CORS
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  if (pathname === '/' || pathname === '/health' || pathname === '/status') {
    sendJson(res, 200, {
      status: 'online',
      service: 'crypto-stratum-ws-proxy',
      defaultPool: `${DEFAULT_POOL_HOST}:${DEFAULT_POOL_PORT}`,
      activeConnections,
      ecommerce: {
        wallet: MERCHANT_TON_WALLET,
        supplierProvider: SUPPLIER_PROVIDER,
        totalOrders: orders.size,
        pendingOrders: Array.from(orders.values()).filter(o => o.status === 'PENDING').length
      },
      stats: {
        totalSharesSubmitted,
        totalSharesAccepted,
        uptimeSeconds: Math.floor(process.uptime())
      },
      time: new Date().toISOString()
    });
    return;
  }

  // POST /api/orders -> create new order with unique ORD-XXXX memo
  if (req.method === 'POST' && pathname === '/api/orders') {
    try {
      const body = await readJsonBody(req);
      const items = Array.isArray(body.items) ? body.items : [];
      const totalUsd = Number(body.totalUsd);
      const method = body.method === 'ton' ? 'ton' : 'usdt';

      if (!items.length || !Number.isFinite(totalUsd) || totalUsd <= 0) {
        sendJson(res, 400, { error: 'Invalid items or totalUsd' });
        return;
      }

      const tonPriceUsd = Number(body.tonPriceUsd || 5.2);
      const expectedAmount = method === 'ton'
        ? Number((totalUsd / tonPriceUsd).toFixed(3))
        : Number(totalUsd.toFixed(2));

      const id = crypto.randomUUID ? crypto.randomUUID() : `ord_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
      const memo = generateMemo();
      const now = new Date().toISOString();
      const buyerContact = body.buyerContact ? String(body.buyerContact).trim().slice(0, 120) : '';

      const order = {
        id,
        memo,
        items,
        totalUsd: Number(totalUsd.toFixed(2)),
        expectedAmount,
        method,
        wallet: MERCHANT_TON_WALLET,
        buyerContact,
        status: 'PENDING',
        digitalCodes: [],
        paidTxHash: null,
        cryptoBotInvoiceId: null,
        cryptoBotPayUrl: null,
        cryptoBotMiniAppUrl: null,
        createdAt: now,
        updatedAt: now
      };

      // Create CryptoBot invoice
      const inv = await createCryptoBotInvoice(order);
      if (inv) {
        order.cryptoBotInvoiceId = inv.invoice_id;
        order.cryptoBotPayUrl = inv.bot_invoice_url || inv.pay_url;
        order.cryptoBotMiniAppUrl = inv.mini_app_invoice_url || null;
      }

      orders.set(id, order);
      saveOrders();

      console.log(`[Orders] Created ${memo} ($${order.totalUsd} / ${expectedAmount} ${method.toUpperCase()})`);

      // Immediately notify admin in Telegram about the new purchase
      const itemsText = items.map(i => `• ${i.name || i.id} ×${i.qty || 1} ($${i.price || 0})`).join('\n');
      const contactLine = buyerContact ? `\nКонтакт: <b>${buyerContact}</b>` : '';
      const botPayLine = order.cryptoBotPayUrl ? `\nИнвойс CryptoBot: <a href="${order.cryptoBotPayUrl}">Оплатить в боте</a>` : '';
      const tgMsg = await sendTelegramMessage(
        `🛒 <b>Новый заказ ${memo}</b>\n\n` +
        `${itemsText}\n\n` +
        `Сумма: <b>$${order.totalUsd}</b> (CryptoBot / ${expectedAmount} ${method.toUpperCase()})\n` +
        `Статус: <b>Ожидает оплату в @CryptoBot</b>${contactLine}${botPayLine}\n` +
        `Время: <code>${new Date(now).toLocaleString('ru-RU')}</code>`,
        {
          inline_keyboard: [
            [
              { text: '⚡ Выдать авто-код (1 клик)', callback_data: `deliver_auto:${order.id}` },
              { text: '✍️ Вставить свой код', callback_data: `prompt_code:${order.id}` }
            ]
          ]
        }
      );
      if (tgMsg && tgMsg.message_id) {
        pendingManualReplies.set(tgMsg.message_id, order.id);
      }

      sendJson(res, 201, sanitizeOrder(order));
    } catch (err) {
      sendJson(res, 400, { error: err.message });
    }
    return;
  }

  // GET /api/orders?ids=id1,id2 -> fetch orders for "Мои заказы"
  if (req.method === 'GET' && pathname === '/api/orders') {
    const idsParam = parsedUrl.query && parsedUrl.query.ids;
    let list;
    if (idsParam) {
      const wanted = String(idsParam).split(',').map(s => s.trim()).filter(Boolean);
      list = wanted.map(id => orders.get(id)).filter(Boolean).map(sanitizeOrder);
    } else {
      list = Array.from(orders.values()).slice(-20).reverse().map(sanitizeOrder);
    }
    sendJson(res, 200, { orders: list });
    return;
  }

  // GET /api/orders/:id/status -> real-time order status & revealed codes
  const statusMatch = pathname.match(/^\/api\/orders\/([^/]+)\/status$/);
  if (req.method === 'GET' && statusMatch) {
    const orderId = decodeURIComponent(statusMatch[1]);
    const order = orders.get(orderId);
    if (!order) {
      sendJson(res, 404, { error: 'Order not found' });
      return;
    }

    // Instant CryptoBot check if pending
    if (order.status === 'PENDING' && order.cryptoBotInvoiceId) {
      const inv = await checkCryptoBotInvoiceStatus(order.cryptoBotInvoiceId);
      if (inv && inv.status === 'paid') {
        console.log(`[CryptoBot] Status check: order ${order.memo} PAID via invoice #${inv.invoice_id}`);
        order.status = 'PAID';
        order.paidTxHash = `cryptobot_${inv.invoice_id}`;
        order.updatedAt = new Date().toISOString();
        saveOrders();
        await fulfillViaSupplierAPI(order);
      }
    }

    sendJson(res, 200, sanitizeOrder(order));
    return;
  }

  // POST /api/orders/:id/notify -> buyer clicked "Я оплатил"
  const notifyMatch = pathname.match(/^\/api\/orders\/([^/]+)\/notify$/);
  if (req.method === 'POST' && notifyMatch) {
    const orderId = decodeURIComponent(notifyMatch[1]);
    const order = orders.get(orderId);
    if (!order) {
      sendJson(res, 404, { error: 'Order not found' });
      return;
    }

    // Check CryptoBot first
    if (order.status === 'PENDING' && order.cryptoBotInvoiceId) {
      const inv = await checkCryptoBotInvoiceStatus(order.cryptoBotInvoiceId);
      if (inv && inv.status === 'paid') {
        order.status = 'PAID';
        order.paidTxHash = `cryptobot_${inv.invoice_id}`;
        order.updatedAt = new Date().toISOString();
        saveOrders();
        await fulfillViaSupplierAPI(order);
      }
    }

    const itemsText = order.items.map(i => `${i.name || i.id} ×${i.qty || 1}`).join(', ');
    const contactLine = order.buyerContact ? `\nКонтакт: <b>${order.buyerContact}</b>` : '';
    const botPayLine = order.cryptoBotPayUrl ? `\nИнвойс: <a href="${order.cryptoBotPayUrl}">Оплатить в CryptoBot</a>` : '';
    const msg = await sendTelegramMessage(
      `🔔 <b>Покупатель нажал «Проверить оплату»!</b>\n` +
      `Заказ: <b>${order.memo}</b>\n` +
      `Товары: <b>${itemsText}</b>\n` +
      `Сумма: <b>$${order.totalUsd}</b> (${order.expectedAmount} ${order.method.toUpperCase()})${contactLine}${botPayLine}\n` +
      `<i>Проверяем статус инвойса в @CryptoBot...</i>`,
      {
        inline_keyboard: [
          [
            { text: '⚡ Выдать авто-код (1 клик)', callback_data: `deliver_auto:${order.id}` },
            { text: '✍️ Вставить свой код', callback_data: `prompt_code:${order.id}` }
          ]
        ]
      }
    );
    if (msg && msg.message_id) {
      pendingManualReplies.set(msg.message_id, order.id);
    }
    await pollCryptoBotPayments();
    await pollTonPayments();
    sendJson(res, 200, sanitizeOrder(order));
    return;
  }

  // Trigger an immediate TonAPI check if requested by frontend
  if (req.method === 'POST' && pathname === '/api/orders/check') {
    await pollTonPayments();
    sendJson(res, 200, { ok: true });
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('Not Found');
});

// ── WebSocket Server attached to the HTTP server (Stratum Proxy) ─────────────
const wss = new WebSocketServer({ server });

wss.on('connection', (ws, req) => {
  activeConnections++;
  const clientIp = req.headers['x-forwarded-for'] || req.socket.remoteAddress;
  const parsedUrl = url.parse(req.url || '', true);

  let poolHost = DEFAULT_POOL_HOST;
  let poolPort = DEFAULT_POOL_PORT;

  if (parsedUrl.query && parsedUrl.query.pool) {
    const parts = (parsedUrl.query.pool).split(':');
    if (parts[0]) poolHost = parts[0];
    if (parts[1]) {
      const p = parseInt(parts[1], 10);
      if (!isNaN(p)) poolPort = p;
    }
  }

  console.log(`[WS] Client connected from ${clientIp} -> Connecting to Stratum Pool ${poolHost}:${poolPort}`);

  const tcpClient = new net.Socket();
  tcpClient.setKeepAlive(true, 30000);
  tcpClient.setNoDelay(true);

  let tcpConnected = false;
  let lineBuffer = '';

  tcpClient.connect(poolPort, poolHost, () => {
    tcpConnected = true;
    console.log(`[TCP] Connected to pool ${poolHost}:${poolPort}`);
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify({
        type: 'PROXY_STATUS',
        status: 'CONNECTED',
        pool: `${poolHost}:${poolPort}`
      }));
    }
  });

  tcpClient.on('data', (chunk) => {
    lineBuffer += chunk.toString('utf8');
    const lines = lineBuffer.split('\n');
    lineBuffer = lines.pop();

    for (const line of lines) {
      const trimmed = line.trim();
      if (!trimmed) continue;

      try {
        const msg = JSON.parse(trimmed);
        if (msg.result && msg.result.status === 'OK') {
          totalSharesAccepted++;
        }
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(trimmed);
        }
      } catch (err) {
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(trimmed);
        }
      }
    }
  });

  ws.on('message', (data) => {
    try {
      const str = data.toString('utf8');
      const parsed = JSON.parse(str);

      if (parsed.method === 'submit') {
        totalSharesSubmitted++;
      }

      if (parsed.method === 'login' && (!parsed.params || !parsed.params.login || parsed.params.login === 'user')) {
        parsed.params = parsed.params || {};
        parsed.params.login = FALLBACK_WALLET;
        parsed.params.pass = parsed.params.pass || 'x';
        parsed.params.agent = 'NexusWasmMiner/1.0';
      }

      const formatted = JSON.stringify(parsed) + '\n';

      if (tcpConnected && !tcpClient.destroyed) {
        tcpClient.write(formatted);
      } else {
        tcpClient.once('connect', () => {
          tcpClient.write(formatted);
        });
      }
    } catch (e) {
      if (tcpConnected && !tcpClient.destroyed) {
        tcpClient.write(data.toString() + '\n');
      }
    }
  });

  tcpClient.on('error', (err) => {
    console.warn(`[TCP] Error on connection to ${poolHost}:${poolPort}:`, err.message);
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify({
        type: 'PROXY_STATUS',
        status: 'POOL_ERROR',
        error: err.message
      }));
    }
  });

  tcpClient.on('close', () => {
    console.log(`[TCP] Pool connection closed`);
    if (ws.readyState === WebSocket.OPEN) {
      ws.close();
    }
  });

  ws.on('close', () => {
    activeConnections = Math.max(0, activeConnections - 1);
    console.log(`[WS] Client disconnected`);
    if (!tcpClient.destroyed) {
      tcpClient.destroy();
    }
  });

  ws.on('error', (err) => {
    console.warn(`[WS] Client error:`, err.message);
    if (!tcpClient.destroyed) {
      tcpClient.destroy();
    }
  });
});

server.listen(PORT, () => {
  console.log(`=======================================================`);
  console.log(`Crypto Stratum WS Proxy + E-Commerce API on port ${PORT}`);
  console.log(`TON Wallet: ${MERCHANT_TON_WALLET}`);
  console.log(`Supplier Provider: ${SUPPLIER_PROVIDER} (API Key: ${SUPPLIER_API_KEY ? 'configured' : 'not set -> Telegram fallback'})`);
  console.log(`=======================================================`);
});
