const http = require('http');
const net = require('net');
const url = require('url');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 8080;
const DEFAULT_POOL_HOST = process.env.DEFAULT_POOL_HOST || 'pool.supportxmr.com';
const DEFAULT_POOL_PORT = parseInt(process.env.DEFAULT_POOL_PORT || '3333', 10);

// Fallback wallet address for anonymous / unconfigured clients
const FALLBACK_WALLET = '44AFFq5kSiGBoZ4NMDwYtN18obc8AemS33DBLWs3H7otRmvJMbxJ445678';

let activeConnections = 0;
let totalSharesSubmitted = 0;
let totalSharesAccepted = 0;

// HTTP Server for Health Checks & Diagnostics
const server = http.createServer((req, res) => {
  const parsedUrl = url.parse(req.url, true);

  // Enable CORS
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  if (parsedUrl.pathname === '/' || parsedUrl.pathname === '/health' || parsedUrl.pathname === '/status') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'online',
      service: 'crypto-stratum-ws-proxy',
      defaultPool: `${DEFAULT_POOL_HOST}:${DEFAULT_POOL_PORT}`,
      activeConnections,
      stats: {
        totalSharesSubmitted,
        totalSharesAccepted,
        uptimeSeconds: Math.floor(process.uptime()),
      },
      time: new Date().toISOString()
    }));
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('Not Found');
});

// WebSocket Server attached to the HTTP server
const wss = new WebSocketServer({ server });

wss.on('connection', (ws, req) => {
  activeConnections++;
  const clientIp = req.headers['x-forwarded-for'] || req.socket.remoteAddress;
  const parsedUrl = url.parse(req.url || '', true);

  // Allow client to request custom pool via query params, e.g. ?pool=zephyr.herominers.com:1123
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

  // Create TCP connection to the mining pool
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

  // Handle incoming pool data (Line-delimited JSON-RPC)
  tcpClient.on('data', (chunk) => {
    lineBuffer += chunk.toString('utf8');
    const lines = lineBuffer.split('\n');
    lineBuffer = lines.pop(); // Keep partial line for next chunk

    for (const line of lines) {
      const trimmed = line.trim();
      if (!trimmed) continue;

      try {
        const msg = JSON.parse(trimmed);
        
        // Track shares accepted by pool
        if (msg.result && msg.result.status === 'OK') {
          totalSharesAccepted++;
        }

        // Forward Stratum pool response to browser WebSocket
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(trimmed);
        }
      } catch (err) {
        // Raw forwarding if not strict JSON
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(trimmed);
        }
      }
    }
  });

  // Forward browser WebSocket messages to Stratum pool TCP socket
  ws.on('message', (data) => {
    try {
      const str = data.toString('utf8');
      const parsed = JSON.parse(str);

      // Track submissions
      if (parsed.method === 'submit') {
        totalSharesSubmitted++;
      }

      // If client didn't supply wallet, fill in default fallback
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
        // Buffer or wait for connect
        tcpClient.once('connect', () => {
          tcpClient.write(formatted);
        });
      }
    } catch (e) {
      // Forward raw string with newline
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
  console.log(`Crypto Stratum WS Proxy listening on port ${PORT}`);
  console.log(`Default Pool: ${DEFAULT_POOL_HOST}:${DEFAULT_POOL_PORT}`);
  console.log(`Health check: http://localhost:${PORT}/health`);
  console.log(`=======================================================`);
});
