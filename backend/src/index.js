const express = require('express');
const cors = require('cors');
const http = require('http');
const net = require('net');
const { Server } = require('socket.io');
const Database = require('better-sqlite3');
const axios = require('axios');
const crypto = require('crypto');

const PORT = process.env.POOL_PORT || 3002;
const STRATUM_PORT = process.env.STRATUM_PORT || 3333;
const CORE_URL = process.env.CORE_URL || 'http://127.0.0.1:8081';
const path = require('path');
const DB_PATH = process.env.POOL_DB || path.resolve(__dirname, '..', 'pool.db');

const db = new Database(DB_PATH);
db.pragma('journal_mode = WAL');
db.exec(`
CREATE TABLE IF NOT EXISTS workers (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  address TEXT NOT NULL,
  worker_name TEXT NOT NULL,
  ip TEXT,
  location TEXT,
  first_seen INTEGER,
  last_seen INTEGER,
  UNIQUE(address, worker_name)
);
CREATE TABLE IF NOT EXISTS shares (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  address TEXT NOT NULL,
  worker_name TEXT NOT NULL,
  job_id TEXT,
  hash TEXT,
  difficulty INTEGER,
  is_block INTEGER DEFAULT 0,
  ts INTEGER
);
CREATE TABLE IF NOT EXISTS blocks_found (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  height INTEGER,
  hash TEXT,
  address TEXT,
  worker_name TEXT,
  ts INTEGER
);
`);

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' } });

// ---------- state ----------
const connections = new Map(); // socket -> { address, worker, ip, location, sessionId, currentJob }
const jobs = new Map(); // jobId -> template
let currentHeight = 0;
let currentDifficulty = 4;
const stats = {
  poolHashrate: 0,
  networkHashrate: 0,
  activeMiners: 0,
  activeWorkers: 0,
  blocksFound: 0,
  acceptedShares: 0,
  rejectedShares: 0,
  currentDifficulty: 4,
  height: 0
};

// ---------- geo ----------
async function geoLookup(ip) {
  if (!ip || ip === '127.0.0.1' || ip === '::1' || ip.startsWith('192.168.') || ip.startsWith('10.') || ip.startsWith('172.')) {
    return 'Local Network';
  }
  try {
    const r = await axios.get(`http://ip-api.com/json/${ip}?fields=status,country,regionName,city`, { timeout: 4000 });
    if (r.data && r.data.status === 'success') {
      return [r.data.city, r.data.regionName, r.data.country].filter(Boolean).join(', ');
    }
  } catch (e) {}
  return 'Unknown';
}

// ---------- core helpers ----------
async function fetchStatus() {
  try {
    const r = await axios.get(`${CORE_URL}/api/status`);
    return r.data;
  } catch (e) { return null; }
}
async function fetchTemplate(minerAddress) {
  try {
    const r = await axios.get(`${CORE_URL}/api/blocktemplate?miner=${encodeURIComponent(minerAddress)}`);
    return r.data;
  } catch (e) { return null; }
}
async function submitBlock(template, nonce) {
  try {
    const r = await axios.post(`${CORE_URL}/api/submitblock`, {
      index: template.index,
      previousHash: template.previousHash,
      timestamp: template.timestamp,
      transactions: template.transactions,
      nonce,
      difficulty: template.difficulty,
      merkleRoot: template.merkleRoot
    });
    return r.data;
  } catch (e) {
    return { ok: false, reason: e.response ? (e.response.data && e.response.data.reason) : e.message };
  }
}

// ---------- hashrate estimation ----------
function estimateHashrate(address, workerName) {
  // shares in last 60s
  const cutoff = Date.now() - 60000;
  const rows = db.prepare('SELECT COUNT(*) as c, AVG(difficulty) as d FROM shares WHERE address=? AND worker_name=? AND ts>?').get(address, workerName, cutoff);
  const count = rows.c || 0;
  const diff = rows.d || currentDifficulty;
  // each share ~ 16^diff hashes
  const hashesPerShare = Math.pow(16, diff);
  return Math.round((count * hashesPerShare) / 60);
}

function broadcastStats() {
  // active workers
  const now = Date.now();
  let activeWorkers = 0;
  const workerList = [];
  for (const [sock, info] of connections.entries()) {
    if (now - info.lastSeen < 30000) {
      activeWorkers++;
      workerList.push({
        address: info.address,
        worker: info.worker,
        ip: info.ip,
        location: info.location,
        hashrate: estimateHashrate(info.address, info.worker),
        status: 'online',
        lastSeen: info.lastSeen
      });
    }
  }
  // distinct miners
  const miners = new Set(workerList.map(w => w.address));
  stats.activeWorkers = activeWorkers;
  stats.activeMiners = miners.size;
  stats.currentDifficulty = currentDifficulty;
  stats.height = currentHeight;
  // pool hashrate = sum worker hashrates
  stats.poolHashrate = workerList.reduce((a, w) => a + w.hashrate, 0);
  // accepted/rejected counts
  stats.acceptedShares = db.prepare('SELECT COUNT(*) as c FROM shares WHERE is_block=0 OR is_block=1').get().c;
  stats.blocksFound = db.prepare('SELECT COUNT(*) as c FROM blocks_found').get().c;
  io.emit('stats', stats);
  io.emit('workers', workerList);
  // per-address aggregate for lookup
}

// ---------- stratum server ----------
const stratum = net.createServer((socket) => {
  socket.setEncoding('utf8');
  let buffer = '';
  const remoteIp = (socket.remoteAddress || '').replace('::ffff:', '');
  const connInfo = { ip: remoteIp, location: 'Resolving...', address: null, worker: null, sessionId: Math.random().toString(36).slice(2), lastSeen: Date.now(), currentJob: null };
  connections.set(socket, connInfo);
  geoLookup(remoteIp).then(loc => { connInfo.location = loc; });

  socket.on('data', (data) => {
    buffer += data;
    let idx;
    while ((idx = buffer.indexOf('\n')) !== -1) {
      const line = buffer.slice(0, idx).trim();
      buffer = buffer.slice(idx + 1);
      if (!line) continue;
      handleStratumMessage(socket, connInfo, line);
    }
  });

  socket.on('close', () => {
    connections.delete(socket);
    broadcastStats();
  });
  socket.on('error', () => {
    connections.delete(socket);
  });
});

function sendJson(socket, obj) {
  try { socket.write(JSON.stringify(obj) + '\n'); } catch (e) {}
}

function handleStratumMessage(socket, info, line) {
  let msg;
  try { msg = JSON.parse(line); } catch (e) { return; }
  info.lastSeen = Date.now();

  if (msg.method === 'login') {
    const address = msg.params && msg.params.login;
    const workerName = (msg.params && msg.params.pass) || 'worker';
    if (!address) {
      sendJson(socket, { id: msg.id, jsonrpc: '2.0', error: { code: -1, message: 'login (wallet address) required' }, result: null });
      return;
    }
    info.address = address;
    info.worker = workerName;
    // upsert worker
    try {
      db.prepare('INSERT OR IGNORE INTO workers (address, worker_name, ip, location, first_seen, last_seen) VALUES (?,?,?,?,?,?)')
        .run(address, workerName, info.ip, info.location, Date.now(), Date.now());
      db.prepare('UPDATE workers SET ip=?, location=?, last_seen=? WHERE address=? AND worker_name=?')
        .run(info.ip, info.location, Date.now(), address, workerName);
    } catch (e) {}
    // send job
    assignJob(socket, info, msg.id);
    return;
  }

  if (msg.method === 'submit') {
    const p = msg.params || {};
    const jobId = p.job_id;
    const nonce = p.nonce;
    const resultHash = p.result;
    const job = jobs.get(jobId);
    let accepted = false;
    let isBlock = false;
    if (job && resultHash && typeof resultHash === 'string') {
      const target = '0'.repeat(job.shareDifficulty);
      if (resultHash.slice(0, job.shareDifficulty) === target) {
        accepted = true;
        // check block
        if (resultHash.slice(0, job.blockDifficulty) === '0'.repeat(job.blockDifficulty)) {
          isBlock = true;
        }
      }
    }
    if (accepted) {
      stats.acceptedShares++;
      db.prepare('INSERT INTO shares (address, worker_name, job_id, hash, difficulty, is_block, ts) VALUES (?,?,?,?,?,?,?)')
        .run(info.address, info.worker, jobId, resultHash, job ? job.shareDifficulty : currentDifficulty, isBlock ? 1 : 0, Date.now());
      if (isBlock && job) {
        submitBlock(job.template, nonce).then((r) => {
          if (r && r.ok) {
            db.prepare('INSERT INTO blocks_found (height, hash, address, worker_name, ts) VALUES (?,?,?,?,?)')
              .run(r.height, r.hash, info.address, info.worker, Date.now());
            stats.blocksFound++;
            io.emit('block', { height: r.height, hash: r.hash, address: info.address, worker: info.worker });
            broadcastStats();
          }
        });
      }
    } else {
      stats.rejectedShares++;
    }
    sendJson(socket, { id: msg.id, jsonrpc: '2.0', error: accepted ? null : { code: -1, message: 'Low difficulty share' }, result: { status: accepted ? 'OK' : 'REJECTED' } });
    broadcastStats();
    return;
  }

  if (msg.method === 'keepalived') {
    sendJson(socket, { id: msg.id, jsonrpc: '2.0', error: null, result: { status: 'KEEPALIVED' } });
    return;
  }

  // unknown
  sendJson(socket, { id: msg.id, jsonrpc: '2.0', error: { code: -1, message: 'Unknown method' }, result: null });
}

async function assignJob(socket, info, replyId) {
  const template = await fetchTemplate(info.address);
  if (!template) {
    sendJson(socket, { id: replyId, jsonrpc: '2.0', error: { code: -1, message: 'no template' }, result: null });
    return;
  }
  const jobId = 'job_' + Math.random().toString(36).slice(2);
  const shareDifficulty = Math.max(1, (template.difficulty || currentDifficulty) - 1);
  const job = {
    jobId,
    shareDifficulty,
    blockDifficulty: template.difficulty || currentDifficulty,
    template
  };
  jobs.set(jobId, job);
  info.currentJob = jobId;
  const blob = `${template.index}|${template.previousHash}|${template.timestamp}|${template.merkleRoot}|${template.difficulty}`;
  const loginResult = {
    id: info.sessionId,
    job: { blob, job_id: jobId, target: shareDifficulty, blockTarget: job.blockDifficulty, height: template.height }
  };
  // login reply includes job
  if (replyId != null) {
    sendJson(socket, { id: replyId, jsonrpc: '2.0', error: null, result: { id: info.sessionId, job: loginResult.job, status: 'OK' } });
  } else {
    // push new job notification
    sendJson(socket, { jsonrpc: '2.0', method: 'job', params: loginResult.job });
  }
}

// push new jobs to all connected miners when height changes
async function pollCore() {
  const st = await fetchStatus();
  if (st) {
    const heightChanged = st.height !== currentHeight;
    currentHeight = st.height;
    currentDifficulty = st.difficulty;
    stats.height = currentHeight;
    stats.currentDifficulty = currentDifficulty;
    if (heightChanged) {
      // assign new job to all
      for (const [socket, info] of connections.entries()) {
        if (info.address) {
          assignJob(socket, info, null);
        }
      }
    }
  }
  broadcastStats();
}
setInterval(pollCore, 5000);
pollCore();

// ---------- REST API ----------
app.get('/api/stats', (req, res) => {
  res.json(stats);
});

app.get('/api/workers', (req, res) => {
  const now = Date.now();
  const list = [];
  for (const [sock, info] of connections.entries()) {
    if (info.address && now - info.lastSeen < 60000) {
      list.push({
        address: info.address,
        worker: info.worker,
        ip: info.ip,
        location: info.location,
        hashrate: estimateHashrate(info.address, info.worker),
        status: 'online',
        lastSeen: info.lastSeen
      });
    }
  }
  res.json(list);
});

app.get('/api/worker/:address', (req, res) => {
  const address = req.params.address;
  // aggregate
  const workers = db.prepare('SELECT * FROM workers WHERE address=?').all(address);
  const shareCount = db.prepare('SELECT COUNT(*) as c FROM shares WHERE address=?').get(address).c;
  const blockCount = db.prepare('SELECT COUNT(*) as c FROM blocks_found WHERE address=?').get(address).c;
  const recentShares = db.prepare('SELECT * FROM shares WHERE address=? ORDER BY ts DESC LIMIT 20').all(address);
  // live hashrate from connections
  let liveHashrate = 0;
  const liveWorkers = [];
  for (const [sock, info] of connections.entries()) {
    if (info.address === address && Date.now() - info.lastSeen < 60000) {
      const hr = estimateHashrate(address, info.worker);
      liveHashrate += hr;
      liveWorkers.push({ worker: info.worker, location: info.location, ip: info.ip, hashrate: hr, status: 'online', lastSeen: info.lastSeen });
    }
  }
  // offline workers from db not live
  const liveNames = new Set(liveWorkers.map(w => w.worker));
  for (const w of workers) {
    if (!liveNames.has(w.worker_name)) {
      liveWorkers.push({ worker: w.worker_name, location: w.location, ip: w.ip, hashrate: 0, status: 'offline', lastSeen: w.last_seen });
    }
  }
  res.json({
    address,
    workers: liveWorkers,
    liveHashrate,
    totalShares: shareCount,
    blocksFound: blockCount,
    recentShares,
    pendingReward: blockCount * 50
  });
});

app.get('/api/blocks', (req, res) => {
  const rows = db.prepare('SELECT * FROM blocks_found ORDER BY ts DESC LIMIT 50').all();
  res.json(rows);
});

app.get('/api/locations', (req, res) => {
  // aggregate by location
  const map = {};
  for (const [sock, info] of connections.entries()) {
    if (info.address && Date.now() - info.lastSeen < 60000) {
      const loc = info.location || 'Unknown';
      if (!map[loc]) map[loc] = { location: loc, miners: 0, hashrate: 0 };
      map[loc].miners++;
      map[loc].hashrate += estimateHashrate(info.address, info.worker);
    }
  }
  res.json(Object.values(map));
});

// ---------- HTTP mining (HTTPS) ----------
const httpJobs = new Map();
app.get('/api/mine/work', async (req, res) => {
  const wallet = req.query.wallet || req.query.address;
  if (!wallet) return res.status(400).json({ error: 'wallet required' });
  const tmpl = await fetchTemplate(wallet);
  if (!tmpl) return res.status(503).json({ error: 'no template' });
  const jobId = 'http_' + crypto.randomBytes(6).toString('hex');
  httpJobs.set(jobId, { template: tmpl, wallet, ts: Date.now() });
  res.json({
    jobId,
    index: tmpl.index,
    previousHash: tmpl.previousHash,
    timestamp: tmpl.timestamp,
    transactions: tmpl.transactions,
    difficulty: tmpl.difficulty,
    merkleRoot: tmpl.merkleRoot,
    miner: wallet
  });
});

app.post('/api/mine/submit', async (req, res) => {
  const { jobId, nonce, hash, wallet } = req.body || {};
  const job = httpJobs.get(jobId);
  if (!job) return res.status(400).json({ ok: false, reason: 'unknown job' });
  // record share
  try {
    db.prepare('INSERT INTO shares (address, worker_name, job_id, hash, difficulty, is_block, ts) VALUES (?,?,?,?,?,?,?)')
      .run(wallet || job.wallet, 'http-miner', jobId, hash, job.template.difficulty, 0, Date.now());
    stats.acceptedShares++;
  } catch (e) {}
  // submit block
  const r = await submitBlock(job.template, nonce);
  if (r && r.ok) {
    try {
      db.prepare('INSERT INTO blocks_found (height, hash, address, worker_name, ts) VALUES (?,?,?,?,?)')
        .run(job.template.index, hash, wallet || job.wallet, 'http-miner', Date.now());
      stats.blocksFound++;
    } catch (e) {}
    httpJobs.delete(jobId);
    return res.json({ ok: true, block: true, ...r });
  }
  res.json({ ok: true, block: false, reason: r && r.reason });
});

io.on('connection', (socket) => {
  socket.emit('stats', stats);
  // send current workers
  broadcastStats();
});

stratum.listen(STRATUM_PORT, '0.0.0.0', () => {
  console.log(`Stratum server listening on ${STRATUM_PORT}`);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Zenthar Pool backend listening on port ${PORT}`);
  console.log(`Core URL: ${CORE_URL}`);
});
