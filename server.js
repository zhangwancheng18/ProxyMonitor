const http = require('node:http');
const net = require('node:net');
const fs = require('node:fs');
const path = require('node:path');
const { spawn, execFileSync } = require('node:child_process');
const { DatabaseSync } = require('node:sqlite');
const {
  computeResidualDirect,
  computeShortLivedCalibration,
  isNightKillWhitelisted
} = require('./lib/metrics');

const BASE_DIR = __dirname;
const CONFIG_PATH = path.join(BASE_DIR, 'config.json');
const DATA_DIR = path.join(BASE_DIR, 'data');
const PUBLIC_DIR = path.resolve(BASE_DIR, 'public');
const HELPER_DIR = path.join(BASE_DIR, 'helper');
const HELPER_SRC = path.join(HELPER_DIR, 'net_helper.cs');
const HELPER_EXE = path.join(HELPER_DIR, 'net_helper.exe');
const DB_PATH = path.join(DATA_DIR, 'traffic.db');

fs.mkdirSync(DATA_DIR, { recursive: true });

const defaultConfig = {
  port: 17897,
  pollIntervalMs: 1000,
  autoDiscover: true,
  systemMonitorEnabled: true,
  clash: {
    enabled: true,
    pipePath: '',
    httpUrl: '',
    secret: '',
    configDir: ''
  },
  v2rayn: {
    enabled: true,
    singboxApiUrl: 'http://127.0.0.1:10814',
    singboxSecret: '',
    xrayMetricsUrl: 'http://127.0.0.1:10812/debug/vars',
    xrayProxyPorts: [10808, 10809]
  },
  customEndpoints: [],
  hourlyLimitMB: 500,
  singleConnUploadLimitMB: 100,
  sustainedUploadSpeedKB: 500,
  sustainedUploadDurationSec: 120,
  directSustainedUploadSpeedKB: 2048,
  nightAutoKillEnabled: true,
  nightStartHour: 0,
  nightEndHour: 7,
  nightKillSingleConnMB: 200,
  nightKillWhitelist: ['git.exe', 'scp.exe', 'rsync.exe', 'onedrive.exe'],
  alertCooldownMin: 15,
  enableDesktopAlert: true
};

function loadConfig() {
  try {
    const raw = JSON.parse(fs.readFileSync(CONFIG_PATH, 'utf8'));
    return {
      ...defaultConfig,
      ...raw,
      clash: { ...defaultConfig.clash, ...(raw.clash || {}) },
      v2rayn: { ...defaultConfig.v2rayn, ...(raw.v2rayn || {}) },
      customEndpoints: Array.isArray(raw.customEndpoints) ? raw.customEndpoints : [],
      nightKillWhitelist: Array.isArray(raw.nightKillWhitelist)
        ? raw.nightKillWhitelist
        : [...defaultConfig.nightKillWhitelist]
    };
  } catch {
    return structuredClone(defaultConfig);
  }
}

let config = loadConfig();

function saveConfig() {
  fs.writeFileSync(CONFIG_PATH, JSON.stringify(config, null, 2), 'utf8');
}

// ============================================================
// SQLite Initialization, Indexes & Safe Migration to v2
// ============================================================
const db = new DatabaseSync(DB_PATH);
db.exec(`
  PRAGMA journal_mode = WAL;
  PRAGMA synchronous = NORMAL;

  CREATE TABLE IF NOT EXISTS hourly_stats_v2 (
    source TEXT NOT NULL,
    hour_key TEXT NOT NULL,
    proxy_up INTEGER NOT NULL DEFAULT 0,
    proxy_down INTEGER NOT NULL DEFAULT 0,
    direct_up INTEGER NOT NULL DEFAULT 0,
    direct_down INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (source, hour_key)
  );

  CREATE TABLE IF NOT EXISTS process_stats_v2 (
    source TEXT NOT NULL,
    date_key TEXT NOT NULL,
    process_name TEXT NOT NULL,
    proxy_up INTEGER NOT NULL DEFAULT 0,
    proxy_down INTEGER NOT NULL DEFAULT 0,
    direct_up INTEGER NOT NULL DEFAULT 0,
    direct_down INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (source, date_key, process_name)
  );

  CREATE TABLE IF NOT EXISTS domain_stats_v2 (
    source TEXT NOT NULL,
    date_key TEXT NOT NULL,
    domain TEXT NOT NULL,
    process_name TEXT NOT NULL,
    proxy_up INTEGER NOT NULL DEFAULT 0,
    proxy_down INTEGER NOT NULL DEFAULT 0,
    direct_up INTEGER NOT NULL DEFAULT 0,
    direct_down INTEGER NOT NULL DEFAULT 0,
    last_chain TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (source, date_key, domain, process_name)
  );

  CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    alert_type TEXT NOT NULL,
    title TEXT NOT NULL,
    message TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT 'clash'
  );

  CREATE INDEX IF NOT EXISTS idx_hourly_hour_key ON hourly_stats_v2(hour_key);
  CREATE INDEX IF NOT EXISTS idx_proc_date_key ON process_stats_v2(date_key);
  CREATE INDEX IF NOT EXISTS idx_domain_date_key ON domain_stats_v2(date_key);
`);

try {
  const cols = db.prepare('PRAGMA table_info(alerts)').all();
  if (!cols.some((c) => c.name === 'source')) {
    db.exec("ALTER TABLE alerts ADD COLUMN source TEXT NOT NULL DEFAULT 'clash'");
  }
} catch {}

(function migrateV1ToV2() {
  const v2Count = db.prepare('SELECT COUNT(*) AS c FROM hourly_stats_v2').get().c;
  if (v2Count > 0) return;

  const tables = db.prepare("SELECT name FROM sqlite_master WHERE type='table'").all().map((r) => r.name);
  if (!tables.includes('hourly_stats')) return;

  db.exec('BEGIN');
  try {
    db.exec(`
      INSERT OR IGNORE INTO hourly_stats_v2 (source, hour_key, proxy_up, proxy_down, direct_up, direct_down)
      SELECT 'clash', hour_key, proxy_up, proxy_down, direct_up, direct_down FROM hourly_stats;
    `);
    if (tables.includes('process_stats')) {
      db.exec(`
        INSERT OR IGNORE INTO process_stats_v2 (source, date_key, process_name, proxy_up, proxy_down, direct_up, direct_down)
        SELECT 'clash', date_key, process_name, proxy_up, proxy_down, direct_up, direct_down FROM process_stats;
      `);
    }
    if (tables.includes('domain_stats')) {
      db.exec(`
        INSERT OR IGNORE INTO domain_stats_v2 (source, date_key, domain, process_name, proxy_up, proxy_down, direct_up, direct_down, last_chain)
        SELECT 'clash', date_key, domain, process_name, proxy_up, proxy_down, direct_up, direct_down, last_chain FROM domain_stats;
      `);
    }
    db.exec('COMMIT');
    console.log('[DB] Migrated historical v1 stats into multi-source v2 tables.');
  } catch (e) {
    db.exec('ROLLBACK');
    console.error('[DB] Migration error:', e.message);
  }
})();

const stmtUpsertHourly = db.prepare(`
  INSERT INTO hourly_stats_v2 (source, hour_key, proxy_up, proxy_down, direct_up, direct_down)
  VALUES (?, ?, ?, ?, ?, ?)
  ON CONFLICT(source, hour_key) DO UPDATE SET
    proxy_up = proxy_up + excluded.proxy_up,
    proxy_down = proxy_down + excluded.proxy_down,
    direct_up = direct_up + excluded.direct_up,
    direct_down = direct_down + excluded.direct_down
`);

const stmtUpsertProcess = db.prepare(`
  INSERT INTO process_stats_v2 (source, date_key, process_name, proxy_up, proxy_down, direct_up, direct_down)
  VALUES (?, ?, ?, ?, ?, ?, ?)
  ON CONFLICT(source, date_key, process_name) DO UPDATE SET
    proxy_up = proxy_up + excluded.proxy_up,
    proxy_down = proxy_down + excluded.proxy_down,
    direct_up = direct_up + excluded.direct_up,
    direct_down = direct_down + excluded.direct_down
`);

const stmtUpsertDomain = db.prepare(`
  INSERT INTO domain_stats_v2 (source, date_key, domain, process_name, proxy_up, proxy_down, direct_up, direct_down, last_chain)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
  ON CONFLICT(source, date_key, domain, process_name) DO UPDATE SET
    proxy_up = proxy_up + excluded.proxy_up,
    proxy_down = proxy_down + excluded.proxy_down,
    direct_up = direct_up + excluded.direct_up,
    direct_down = direct_down + excluded.direct_down,
    last_chain = excluded.last_chain
`);

const stmtInsertAlert = db.prepare(`
  INSERT INTO alerts (created_at, alert_type, title, message, source)
  VALUES (?, ?, ?, ?, ?)
`);

// ============================================================
// Write-Behind Batch Buffer (cuts SQLite disk writes by ~85%)
// ============================================================
const FLUSH_INTERVAL_MS = 8000;
const pendingHourly = new Map();  // "source|||hourKey" -> { source, hourKey, pUp, pDown, dUp, dDown }
const pendingProcess = new Map(); // "source|||dateKey|||procName" -> { source, dateKey, procName, pUp, pDown, dUp, dDown }
const pendingDomain = new Map();  // "source|||dateKey|||host|||procName" -> { source, dateKey, host, procName, pUp, pDown, dUp, dDown, chain }
const historyCache = new Map();   // sourceFilter -> { fetchedAt, allTimeRow, dailyHistory }

function queueWriteDeltas(sourceId, dateKey, hourKey, tickProxyUp, tickProxyDown, tickDirectUp, tickDirectDown, procDeltas, domainDeltas) {
  if (tickProxyUp + tickProxyDown + tickDirectUp + tickDirectDown <= 0) return;

  const hKey = `${sourceId}|||${hourKey}`;
  const hAgg = pendingHourly.get(hKey) || { source: sourceId, hourKey, pUp: 0, pDown: 0, dUp: 0, dDown: 0 };
  hAgg.pUp += tickProxyUp;
  hAgg.pDown += tickProxyDown;
  hAgg.dUp += tickDirectUp;
  hAgg.dDown += tickDirectDown;
  pendingHourly.set(hKey, hAgg);

  if (procDeltas) {
    for (const [procName, agg] of procDeltas.entries()) {
      const pKey = `${sourceId}|||${dateKey}|||${procName}`;
      const pAgg = pendingProcess.get(pKey) || { source: sourceId, dateKey, procName, pUp: 0, pDown: 0, dUp: 0, dDown: 0 };
      pAgg.pUp += agg.pUp;
      pAgg.pDown += agg.pDown;
      pAgg.dUp += agg.dUp;
      pAgg.dDown += agg.dDown;
      pendingProcess.set(pKey, pAgg);
    }
  }

  if (domainDeltas) {
    for (const agg of domainDeltas.values()) {
      const dKey = `${sourceId}|||${dateKey}|||${agg.host}|||${agg.procName}`;
      const dAgg = pendingDomain.get(dKey) || { source: sourceId, dateKey, host: agg.host, procName: agg.procName, pUp: 0, pDown: 0, dUp: 0, dDown: 0, chain: agg.chain || '' };
      dAgg.pUp += agg.pUp;
      dAgg.pDown += agg.pDown;
      dAgg.dUp += agg.dUp;
      dAgg.dDown += agg.dDown;
      if (agg.chain) dAgg.chain = agg.chain;
      pendingDomain.set(dKey, dAgg);
    }
  }
}

function flushPendingWrites() {
  if (pendingHourly.size === 0 && pendingProcess.size === 0 && pendingDomain.size === 0) return;
  db.exec('BEGIN');
  try {
    for (const h of pendingHourly.values()) {
      stmtUpsertHourly.run(h.source, h.hourKey, h.pUp, h.pDown, h.dUp, h.dDown);
    }
    for (const p of pendingProcess.values()) {
      stmtUpsertProcess.run(p.source, p.dateKey, p.procName, p.pUp, p.pDown, p.dUp, p.dDown);
    }
    for (const d of pendingDomain.values()) {
      stmtUpsertDomain.run(d.source, d.dateKey, d.host, d.procName, d.pUp, d.pDown, d.dUp, d.dDown, d.chain);
    }
    db.exec('COMMIT');
    pendingHourly.clear();
    pendingProcess.clear();
    pendingDomain.clear();
    historyCache.clear();
  } catch (e) {
    try { db.exec('ROLLBACK'); } catch {}
    console.error('[DB] Flush error:', e.message);
  }
}

setInterval(flushPendingWrites, FLUSH_INTERVAL_MS);

// ============================================================
// Formatting & Time Helpers
// ============================================================
function pad2(n) { return String(n).padStart(2, '0'); }
function getDateKey(d = new Date()) {
  return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())}`;
}
function getMonthKey(d = new Date()) {
  return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}`;
}
function getHourKey(d = new Date()) {
  return `${getDateKey(d)} ${pad2(d.getHours())}:00`;
}
function formatNow(d = new Date()) {
  return `${getDateKey(d)} ${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
}
function formatBytes(bytes) {
  if (!bytes || bytes <= 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let i = 0, v = bytes;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return `${v.toFixed(i >= 2 ? 2 : 1)} ${units[i]}`;
}
function isNightHour(hour) {
  const s = Number(config.nightStartHour) || 0;
  const e = Number(config.nightEndHour) || 7;
  if (s === e) return false;
  return s < e ? (hour >= s && hour < e) : (hour >= s || hour < e);
}

// ============================================================
// Resident Native System NIC & TCP Helper (Zero Admin, <0.1% CPU)
// ============================================================
let helperProc = null;
let helperStdoutBuf = '';
let latestHelperSample = null; // { sent, recv, adapters, directConns, xrayClients, receivedAt }
let prevNicStats = null;       // { sent, recv }
let helperRestartTimer = null;

function ensureHelperCompiled() {
  if (fs.existsSync(HELPER_EXE)) return true;
  if (!fs.existsSync(HELPER_SRC)) return false;
  const csc = 'C:\\Windows\\Microsoft.NET\\Framework64\\v4.0.30319\\csc.exe';
  if (!fs.existsSync(csc)) return false;
  try {
    execFileSync(csc, [
      '/nologo', '/target:exe', '/platform:anycpu', '/optimize+',
      '/utf8output', '/codepage:65001', `/out:${HELPER_EXE}`, HELPER_SRC
    ], { timeout: 15000, windowsHide: true });
    console.log('[Helper] Compiled net_helper.exe automatically.');
    return fs.existsSync(HELPER_EXE);
  } catch (e) {
    console.error('[Helper] Auto-compile failed:', e.message);
    return false;
  }
}

function startSystemHelper() {
  if (helperProc || !config.systemMonitorEnabled) return;
  if (!ensureHelperCompiled()) return;

  try {
    const portsArg = (config.v2rayn.xrayProxyPorts || [10808, 10809]).join(',');
    const child = spawn(HELPER_EXE, [portsArg], {
      stdio: ['pipe', 'pipe', 'ignore'],
      windowsHide: true
    });
    helperProc = child;
    helperStdoutBuf = '';

    child.stdout.on('data', (chunk) => {
      helperStdoutBuf += chunk.toString('utf8');
      let nl;
      while ((nl = helperStdoutBuf.indexOf('\n')) !== -1) {
        const line = helperStdoutBuf.slice(0, nl).trim();
        helperStdoutBuf = helperStdoutBuf.slice(nl + 1);
        if (!line) continue;
        try {
          const parsed = JSON.parse(line);
          latestHelperSample = { ...parsed, receivedAt: Date.now() };
          if (Array.isArray(parsed.xrayClients)) {
            cachedXrayClients = parsed.xrayClients;
          }
        } catch {}
      }
    });

    child.on('exit', () => {
      if (helperProc === child) {
        helperProc = null;
        prevNicStats = null;
        if (config.systemMonitorEnabled && !isShuttingDown) {
          clearTimeout(helperRestartTimer);
          helperRestartTimer = setTimeout(startSystemHelper, 5000);
        }
      }
    });
  } catch (e) {
    console.error('[Helper] Failed to start:', e.message);
  }
}

function stopSystemHelper() {
  clearTimeout(helperRestartTimer);
  if (helperProc) {
    try { helperProc.stdin.end(); } catch {}
    try { helperProc.kill(); } catch {}
    helperProc = null;
  }
  prevNicStats = null;
  latestHelperSample = null;
}

// ============================================================
// Low-Level Transport: Named Pipe & Local HTTP
// ============================================================
function requestPipe(pipePath, method, reqPath, secret = '', body = '') {
  return new Promise((resolve, reject) => {
    const client = net.createConnection(pipePath);
    const chunks = [];
    let settled = false;

    const timer = setTimeout(() => {
      if (!settled) { settled = true; client.destroy(); reject(new Error('Pipe timeout')); }
    }, 3000);

    client.on('connect', () => {
      const bodyBuf = Buffer.from(body, 'utf8');
      let req = `${method} ${reqPath} HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n`;
      if (secret) req += `Authorization: Bearer ${secret}\r\n`;
      if (bodyBuf.length > 0) {
        req += `Content-Type: application/json\r\nContent-Length: ${bodyBuf.length}\r\n`;
      }
      req += '\r\n';
      client.write(req);
      if (bodyBuf.length > 0) client.write(bodyBuf);
    });

    client.on('data', (chunk) => chunks.push(chunk));
    client.on('end', () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      const raw = Buffer.concat(chunks).toString('utf8');
      const sepIdx = raw.indexOf('\r\n\r\n');
      const statusLine = raw.split('\r\n')[0] || '';
      const statusCode = Number((statusLine.match(/\s(\d{3})/) || [])[1] || 0);
      const bodyPart = sepIdx === -1 ? '' : raw.slice(sepIdx + 4);
      resolve({ statusCode, statusLine, body: bodyPart });
    });
    client.on('error', (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      reject(err);
    });
  });
}

function requestHttp(fullUrl, method = 'GET', secret = '', body = '') {
  return new Promise((resolve, reject) => {
    let urlObj;
    try { urlObj = new URL(fullUrl); } catch (e) { return reject(e); }

    const bodyBuf = Buffer.from(body, 'utf8');
    const headers = { Connection: 'close' };
    if (secret) headers.Authorization = `Bearer ${secret}`;
    if (bodyBuf.length > 0) {
      headers['Content-Type'] = 'application/json';
      headers['Content-Length'] = bodyBuf.length;
    }

    const req = http.request({
      hostname: urlObj.hostname,
      port: urlObj.port || 80,
      path: urlObj.pathname + urlObj.search,
      method,
      headers,
      timeout: 3000
    }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => {
        resolve({
          statusCode: res.statusCode || 0,
          statusLine: `HTTP/${res.httpVersion} ${res.statusCode} ${res.statusMessage}`,
          body: Buffer.concat(chunks).toString('utf8')
        });
      });
    });

    req.on('timeout', () => { req.destroy(new Error('HTTP timeout')); });
    req.on('error', reject);
    if (bodyBuf.length > 0) req.write(bodyBuf);
    req.end();
  });
}

function queryClashEndpoint(endpoint, method, reqPath, body = '') {
  if (endpoint.type === 'pipe') {
    return requestPipe(endpoint.pipePath, method, reqPath, endpoint.secret, body);
  }
  const base = endpoint.url.replace(/\/+$/, '');
  return requestHttp(`${base}${reqPath}`, method, endpoint.secret, body);
}

// ============================================================
// Zero-Config Auto-Discovery for Clash / Mihomo (Any PC)
// ============================================================
let discoveredClash = {
  dir: null,
  profilesYaml: null,
  scriptJs: null,
  runtimeYaml: null,
  endpoints: [],
  detectedAt: 0
};

function discoverClashEnvironment(force = false) {
  const now = Date.now();
  if (!force && now - discoveredClash.detectedAt < 30000 && discoveredClash.endpoints.length > 0) {
    return discoveredClash;
  }

  const appData = process.env.APPDATA || '';
  const candidates = [];
  if (config.clash.configDir) candidates.push(config.clash.configDir);
  if (appData) {
    candidates.push(
      path.join(appData, 'io.github.clash-verge-rev.clash-verge-rev'),
      path.join(appData, 'cashrev'),
      path.join(appData, 'clash-verge'),
      path.join(appData, 'mihomo-party'),
      path.join(appData, 'clash-nyanpasu'),
      path.join(appData, 'flclash')
    );
  }

  let bestDir = null;
  let bestMtime = -1;
  for (const dir of candidates) {
    if (!dir || !fs.existsSync(dir)) continue;
    let mtime = 0;
    for (const f of ['profiles.yaml', 'config.yaml', 'clash-verge.yaml', 'caserg.yaml']) {
      const fp = path.join(dir, f);
      if (fs.existsSync(fp)) {
        try { mtime = Math.max(mtime, fs.statSync(fp).mtimeMs); } catch {}
      }
    }
    if (mtime > bestMtime) {
      bestMtime = mtime;
      bestDir = dir;
    }
  }

  let runtimeYaml = null;
  let profilesYaml = null;
  let scriptJs = null;
  let parsedPipe = '';
  let parsedHttp = '';
  let parsedSecret = '';

  if (bestDir) {
    const pYaml = path.join(bestDir, 'profiles.yaml');
    if (fs.existsSync(pYaml)) profilesYaml = pYaml;

    const sJs = path.join(bestDir, 'profiles', 'Script.js');
    if (fs.existsSync(sJs)) scriptJs = sJs;
    else if (fs.existsSync(path.join(bestDir, 'profiles'))) scriptJs = sJs;

    let rtMtime = -1;
    for (const rtName of ['clash-verge.yaml', 'caserg.yaml']) {
      const fp = path.join(bestDir, rtName);
      if (fs.existsSync(fp)) {
        try {
          const mt = fs.statSync(fp).mtimeMs;
          if (mt > rtMtime) { rtMtime = mt; runtimeYaml = fp; }
        } catch {}
      }
    }

    for (const cfgFile of [runtimeYaml, path.join(bestDir, 'config.yaml')]) {
      if (!cfgFile || !fs.existsSync(cfgFile)) continue;
      try {
        const fd = fs.openSync(cfgFile, 'r');
        const buf = Buffer.alloc(4096);
        const bytesRead = fs.readSync(fd, buf, 0, buf.length, 0);
        fs.closeSync(fd);
        const head = buf.slice(0, bytesRead).toString('utf8');

        if (!parsedPipe) {
          const m = head.match(/^external-controller-pipe:\s*['"]?([^\r\n'"]+)['"]?/m);
          if (m && m[1].trim()) parsedPipe = m[1].trim();
        }
        if (!parsedHttp) {
          const m = head.match(/^external-controller:\s*['"]?([^\r\n'"]+)['"]?/m);
          if (m && m[1].trim()) {
            const val = m[1].trim();
            parsedHttp = val.startsWith('http') ? val : `http://${val.replace(/^0\.0\.0\.0:/, '127.0.0.1:').replace(/^:/, '127.0.0.1:')}`;
          }
        }
        if (!parsedSecret) {
          const m = head.match(/^secret:\s*['"]?([^\r\n'"]*)['"]?/m);
          if (m && m[1].trim()) parsedSecret = m[1].trim();
        }
      } catch {}
    }
  }

  const secret = config.clash.secret || parsedSecret || '';
  const endpoints = [];
  if (config.clash.pipePath) endpoints.push({ type: 'pipe', pipePath: config.clash.pipePath, secret });
  if (config.clash.httpUrl) endpoints.push({ type: 'http', url: config.clash.httpUrl, secret });
  if (parsedPipe && parsedPipe !== config.clash.pipePath) endpoints.push({ type: 'pipe', pipePath: parsedPipe, secret });
  if (parsedHttp && parsedHttp !== config.clash.httpUrl) endpoints.push({ type: 'http', url: parsedHttp, secret });

  const fallbackPipes = ['\\\\.\\pipe\\verge-mihomo', '\\\\.\\pipe\\mihomo-party'];
  for (const fp of fallbackPipes) {
    if (!endpoints.some((e) => e.pipePath === fp)) {
      endpoints.push({ type: 'pipe', pipePath: fp, secret });
    }
  }
  for (const fu of ['http://127.0.0.1:9097', 'http://127.0.0.1:9090']) {
    if (!endpoints.some((e) => e.url === fu)) {
      endpoints.push({ type: 'http', url: fu, secret });
    }
  }

  discoveredClash = {
    dir: bestDir,
    profilesYaml,
    scriptJs,
    runtimeYaml,
    endpoints,
    detectedAt: now
  };
  return discoveredClash;
}

let cachedSubInfo = { data: null, fetchedAt: 0 };
function getSubscriptionInfo() {
  const now = Date.now();
  if (cachedSubInfo.data && now - cachedSubInfo.fetchedAt < 30000) return cachedSubInfo.data;
  const env = discoverClashEnvironment();
  if (!env.profilesYaml || !fs.existsSync(env.profilesYaml)) return null;
  try {
    const text = fs.readFileSync(env.profilesYaml, 'utf8');
    const curMatch = text.match(/^current:\s*(\S+)/m);
    if (!curMatch) return null;
    const currentUid = curMatch[1].trim();
    const blocks = text.split(/^- uid:\s*/m).slice(1);
    for (const blk of blocks) {
      if (blk.split(/\r?\n/)[0].trim() !== currentUid) continue;
      const nameMatch = blk.match(/^\s+name:\s*(.+)$/m);
      const upMatch = blk.match(/^\s+upload:\s*(\d+)/m);
      const downMatch = blk.match(/^\s+download:\s*(\d+)/m);
      const totalMatch = blk.match(/^\s+total:\s*(\d+)/m);
      const expireMatch = blk.match(/^\s+expire:\s*(\d+)/m);
      const upload = upMatch ? Number(upMatch[1]) : 0;
      const download = downMatch ? Number(downMatch[1]) : 0;
      const info = {
        uid: currentUid,
        name: nameMatch ? nameMatch[1].trim().replace(/^['"]|['"]$/g, '') : currentUid,
        upload,
        download,
        used: upload + download,
        total: totalMatch ? Number(totalMatch[1]) : 0,
        expireTs: expireMatch ? Number(expireMatch[1]) : 0
      };
      cachedSubInfo = { data: info, fetchedAt: now };
      return info;
    }
  } catch {}
  return null;
}

// ============================================================
// Clash Custom Rules (Script.js + Runtime YAML + Hot Reload)
// ============================================================
const RULE_REGEX = /^(DOMAIN|DOMAIN-SUFFIX|PROCESS-NAME),([a-zA-Z0-9._-]+),(DIRECT|REJECT)$/;

function readCustomRules() {
  const env = discoverClashEnvironment();
  if (!env.scriptJs || !fs.existsSync(env.scriptJs)) return [];
  try {
    const src = fs.readFileSync(env.scriptJs, 'utf8');
    const arrMatch = src.match(/prependRules\s*=\s*\[([\s\S]*?)\]/);
    if (!arrMatch) return [];
    const rules = [];
    const strRe = /["']([^"']+)["']/g;
    let m;
    while ((m = strRe.exec(arrMatch[1])) !== null) rules.push(m[1].trim());
    return rules;
  } catch {
    return [];
  }
}

function writeCustomRulesToFiles(rules) {
  const env = discoverClashEnvironment(true);
  if (!env.scriptJs) throw new Error('未检测到 Clash Verge 配置目录，无法写入自定义规则');

  const scriptContent = `// Keep dev/background updaters direct and block telemetry across subscription updates.
function main(config, profileName) {
  const prependRules = [
${rules.map((r) => `    ${JSON.stringify(r)}`).join(',\n')}
  ];
  const rules = Array.isArray(config.rules) ? config.rules : [];
  config.rules = prependRules.concat(rules.filter(function (item) {
    return prependRules.indexOf(item) === -1;
  }));
  return config;
}
`;
  const oldRules = new Set(readCustomRules());
  fs.writeFileSync(env.scriptJs, scriptContent, 'utf8');

  if (env.runtimeYaml && fs.existsSync(env.runtimeYaml)) {
    const raw = fs.readFileSync(env.runtimeYaml, 'utf8');
    const eol = raw.includes('\r\n') ? '\r\n' : '\n';
    const lines = raw.split(/\r?\n/);
    const rulesIdx = lines.findIndex((l) => l === 'rules:');
    if (rulesIdx !== -1) {
      const newRuleSet = new Set(rules);
      const newPayloads = new Set(rules.map((r) => r.split(',').slice(0, 2).join(',')));
      let i = rulesIdx + 1;
      const keptAfter = [];
      let scanned = 0;
      while (i < lines.length && lines[i].startsWith('- ')) {
        const val = lines[i].slice(2).trim().replace(/^['"]|['"]$/g, '');
        const key = val.split(',').slice(0, 2).join(',');
        if (scanned < 60 && (oldRules.has(val) || newRuleSet.has(val) || newPayloads.has(key))) {
          i++; scanned++; continue;
        }
        keptAfter.push(lines[i]);
        i++; scanned++;
      }
      const merged = [
        ...lines.slice(0, rulesIdx + 1),
        ...rules.map((r) => `- ${r}`),
        ...keptAfter,
        ...lines.slice(i)
      ].join(eol);
      fs.writeFileSync(env.runtimeYaml, merged, 'utf8');
    }
  }
}

async function applyCustomRules(rules, closeMatchingRule = null) {
  writeCustomRulesToFiles(rules);
  const env = discoverClashEnvironment();
  let status = 'Saved';
  if (activeClashEndpoint && env.runtimeYaml) {
    const resp = await queryClashEndpoint(activeClashEndpoint, 'PUT', '/configs?force=true', JSON.stringify({ path: env.runtimeYaml }));
    status = resp.statusLine;
  }

  let closedCount = 0;
  if (closeMatchingRule) {
    const [rType, rPayload] = closeMatchingRule.split(',');
    for (const c of getAllActiveConnections()) {
      if (!c.canClose) continue;
      const matchDomain = rType === 'DOMAIN' && c.host === rPayload;
      const matchSuffix = rType === 'DOMAIN-SUFFIX' && (c.host === rPayload || c.host.endsWith('.' + rPayload));
      const matchProc = rType === 'PROCESS-NAME' && c.process.toLowerCase() === rPayload.toLowerCase();
      if (matchDomain || matchSuffix || matchProc) {
        if (await closeConnectionBySource(c.source, c.id)) closedCount++;
      }
    }
  }
  return { status, closedCount };
}

// ============================================================
// Windows Desktop Notification
// ============================================================
function sendWindowsAlert(title, message) {
  if (!config.enableDesktopAlert) return;
  const safeTitle = String(title).replace(/'/g, "''");
  const safeMsg = String(message).replace(/'/g, "''");
  const psScript = `
    Add-Type -AssemblyName System.Windows.Forms
    Add-Type -AssemblyName System.Drawing
    $notify = New-Object System.Windows.Forms.NotifyIcon
    $notify.Icon = [System.Drawing.SystemIcons]::Warning
    $notify.BalloonTipIcon = [System.Windows.Forms.ToolTipIcon]::Warning
    $notify.BalloonTipTitle = '${safeTitle}'
    $notify.BalloonTipText = '${safeMsg}'
    $notify.Visible = $true
    $notify.ShowBalloonTip(10000)
    Start-Sleep -Seconds 6
    $notify.Dispose()
  `;
  try {
    const child = spawn('powershell.exe', [
      '-NoLogo', '-NoProfile', '-NonInteractive', '-WindowStyle', 'Hidden',
      '-Command', psScript
    ], { detached: true, stdio: 'ignore' });
    child.unref();
  } catch {}
}

// ============================================================
// Multi-Proxy + System NIC Runtime State & Adapters
// ============================================================
const PROXY_CORE_PROCS = new Set([
  'xray.exe', 'sing-box.exe', 'verge-mihomo.exe', 'mihomo.exe', 'v2ray.exe', 'clash.exe'
]);

const alertCooldowns = new Map();
const killedConns = new Set();
let highUploadStartMs = 0;
let highDirectUploadStartMs = 0;
let isShuttingDown = false;

let activeClashEndpoint = null;
const activeCustomEndpoints = new Map();

const sourceStates = new Map();
const seenConnsBySource = new Map();
const prevTotalsBySource = new Map(); // sourceId -> { upTotal, downTotal }
const proxyShareBySource = new Map(); // sourceId -> EMA ratio in [0,1]
const firstPollBySource = new Set();
let prevXrayStats = null;
let cachedXrayClients = [];

const combinedSpeedHistory = [];

function ensureSourceState(id, name, isSystem = false) {
  if (!sourceStates.has(id)) {
    sourceStates.set(id, {
      id,
      name,
      isSystem,
      detail: '',
      connected: false,
      lastUpdated: null,
      proxyUpSpeed: 0,
      proxyDownSpeed: 0,
      directUpSpeed: 0,
      directDownSpeed: 0,
      activeConnections: [],
      speedHistory: [],
      canCloseConn: !isSystem
    });
  }
  const st = sourceStates.get(id);
  st.name = name;
  st.isSystem = isSystem;
  return st;
}

function resetSourceTracking(sourceId) {
  seenConnsBySource.delete(sourceId);
  prevTotalsBySource.delete(sourceId);
  firstPollBySource.delete(sourceId);
}

function getAllActiveConnections(sourceFilter = 'all') {
  const out = [];
  for (const [sid, st] of sourceStates.entries()) {
    if (sourceFilter !== 'all' && sid !== sourceFilter) continue;
    if (!st.connected) continue;
    out.push(...st.activeConnections);
  }
  out.sort((a, b) => (b.upload + b.download) - (a.upload + a.download));
  return out;
}

function isProxyChain(chains) {
  if (!Array.isArray(chains) || chains.length === 0) return false;
  return !chains.some((ch) => {
    const u = String(ch).toUpperCase();
    return u === 'DIRECT' || u === 'REJECT' || u === 'REJECT-DROP' || u === 'PASS' || u === 'BLOCK';
  });
}

function triggerAlert(alertKey, alertType, title, message, source = 'all') {
  const now = Date.now();
  const cooldownMs = (config.alertCooldownMin || 15) * 60 * 1000;
  const lastFired = alertCooldowns.get(alertKey) || 0;
  if (now - lastFired < cooldownMs) return;
  alertCooldowns.set(alertKey, now);
  stmtInsertAlert.run(formatNow(), alertType, title, message, source);
  console.log(`[ALERT][${source}] ${title}: ${message}`);
  sendWindowsAlert(title, message);
}

async function closeConnectionBySource(sourceId, connId) {
  try {
    if (sourceId === 'clash' && activeClashEndpoint) {
      await queryClashEndpoint(activeClashEndpoint, 'DELETE', `/connections/${encodeURIComponent(connId)}`);
      return true;
    }
    if (sourceId === 'v2rayn' && config.v2rayn.singboxApiUrl) {
      const ep = { type: 'http', url: config.v2rayn.singboxApiUrl, secret: config.v2rayn.singboxSecret || '' };
      await queryClashEndpoint(ep, 'DELETE', `/connections/${encodeURIComponent(connId)}`);
      return true;
    }
    if (activeCustomEndpoints.has(sourceId)) {
      await queryClashEndpoint(activeCustomEndpoints.get(sourceId), 'DELETE', `/connections/${encodeURIComponent(connId)}`);
      return true;
    }
  } catch {}
  return false;
}

// Generic processor for any Clash-API compatible /connections payload (with short-lived calibration)
function processClashConnections(sourceId, sourceName, payload, elapsedSec, nowDate, { ignoreCoreDirect = false } = {}) {
  const conns = Array.isArray(payload.connections) ? payload.connections : [];
  if (!seenConnsBySource.has(sourceId)) seenConnsBySource.set(sourceId, new Map());
  const seenMap = seenConnsBySource.get(sourceId);
  const isFirst = !firstPollBySource.has(sourceId);
  const inNightWindow = config.nightAutoKillEnabled && isNightHour(nowDate.getHours());

  let tickProxyUp = 0, tickProxyDown = 0, tickDirectUp = 0, tickDirectDown = 0;
  const currentIds = new Set();
  const formattedConns = [];
  const procDeltas = new Map();
  const domainDeltas = new Map();
  const toAutoKill = [];

  const singleLimitBytes = (config.singleConnUploadLimitMB || 0) * 1024 * 1024;
  const nightKillBytes = (config.nightKillSingleConnMB || 200) * 1024 * 1024;

  for (const c of conns) {
    currentIds.add(c.id);
    const up = Number(c.upload) || 0;
    const down = Number(c.download) || 0;
    const prev = seenMap.get(c.id);

    let dUp = 0, dDown = 0;
    if (prev) {
      dUp = Math.max(0, up - prev.upload);
      dDown = Math.max(0, down - prev.download);
    } else if (!isFirst) {
      dUp = up;
      dDown = down;
    }
    seenMap.set(c.id, { upload: up, download: down });

    const meta = c.metadata || {};
    const host = meta.host || meta.destinationIP || 'unknown';
    const procPath = meta.processPath || '';
    const procName = procPath ? path.basename(procPath) : (meta.process || 'Unknown');
    const chains = Array.isArray(c.chains) ? c.chains : [];
    const chainStr = chains.join(' -> ');
    const isProxy = isProxyChain(chains);

    if (ignoreCoreDirect && !isProxy && PROXY_CORE_PROCS.has(procName.toLowerCase())) {
      continue;
    }

    if (dUp > 0 || dDown > 0) {
      if (isProxy) { tickProxyUp += dUp; tickProxyDown += dDown; }
      else { tickDirectUp += dUp; tickDirectDown += dDown; }

      const pAgg = procDeltas.get(procName) || { pUp: 0, pDown: 0, dUp: 0, dDown: 0 };
      if (isProxy) { pAgg.pUp += dUp; pAgg.pDown += dDown; }
      else { pAgg.dUp += dUp; pAgg.dDown += dDown; }
      procDeltas.set(procName, pAgg);

      const dKey = `${host}|||${procName}`;
      const dAgg = domainDeltas.get(dKey) || { host, procName, pUp: 0, pDown: 0, dUp: 0, dDown: 0, chain: chainStr };
      if (isProxy) { dAgg.pUp += dUp; dAgg.pDown += dDown; }
      else { dAgg.dUp += dUp; dAgg.dDown += dDown; }
      dAgg.chain = chainStr;
      domainDeltas.set(dKey, dAgg);
    }

    if (isProxy && singleLimitBytes > 0 && up >= singleLimitBytes) {
      triggerAlert(
        `conn:${sourceId}:${c.id}`,
        'single_conn_upload',
        `[${sourceName}] 代理单连接上传超标`,
        `进程 ${procName} 向 ${host} 已上传 ${formatBytes(up)}（阈值 ${config.singleConnUploadLimitMB} MB）`,
        sourceId
      );
    }

    if (
      inNightWindow &&
      isProxy &&
      nightKillBytes > 0 &&
      up >= nightKillBytes &&
      !killedConns.has(`${sourceId}:${c.id}`) &&
      !isNightKillWhitelisted(procName, host, config.nightKillWhitelist)
    ) {
      killedConns.add(`${sourceId}:${c.id}`);
      toAutoKill.push({ sourceId, sourceName, id: c.id, procName, host, up });
    }

    formattedConns.push({
      id: c.id,
      source: sourceId,
      sourceName,
      host,
      port: meta.destinationPort || '',
      network: meta.network || 'tcp',
      process: procName,
      processPath: procPath,
      isProxy,
      chain: chainStr,
      upload: up,
      download: down,
      upSpeed: Math.round(dUp / elapsedSec),
      downSpeed: Math.round(dDown / elapsedSec),
      start: c.start || '',
      canClose: true
    });
  }

  // Short-lived & tail-traffic calibration using top-level uploadTotal / downloadTotal
  const hasTotals = typeof payload.uploadTotal === 'number' && typeof payload.downloadTotal === 'number';
  if (hasTotals) {
    const curUpTotal = Math.max(0, Number(payload.uploadTotal) || 0);
    const curDownTotal = Math.max(0, Number(payload.downloadTotal) || 0);
    const prevTotals = prevTotalsBySource.get(sourceId);
    prevTotalsBySource.set(sourceId, { upTotal: curUpTotal, downTotal: curDownTotal });

    if (prevTotals && !isFirst) {
      const totalUpDelta = curUpTotal >= prevTotals.upTotal ? (curUpTotal - prevTotals.upTotal) : curUpTotal;
      const totalDownDelta = curDownTotal >= prevTotals.downTotal ? (curDownTotal - prevTotals.downTotal) : curDownTotal;
      const prevShare = proxyShareBySource.has(sourceId) ? proxyShareBySource.get(sourceId) : 0.6;
      const cal = computeShortLivedCalibration(
        totalUpDelta, totalDownDelta,
        tickProxyUp, tickProxyDown, tickDirectUp, tickDirectDown,
        prevShare
      );
      proxyShareBySource.set(sourceId, cal.nextProxyShare);

      const extraSum = cal.extraProxyUp + cal.extraProxyDown + cal.extraDirectUp + cal.extraDirectDown;
      if (extraSum > 0) {
        tickProxyUp += cal.extraProxyUp;
        tickProxyDown += cal.extraProxyDown;
        tickDirectUp += cal.extraDirectUp;
        tickDirectDown += cal.extraDirectDown;

        const shortLabel = '(short-lived)';
        const pAgg = procDeltas.get(shortLabel) || { pUp: 0, pDown: 0, dUp: 0, dDown: 0 };
        pAgg.pUp += cal.extraProxyUp;
        pAgg.pDown += cal.extraProxyDown;
        pAgg.dUp += cal.extraDirectUp;
        pAgg.dDown += cal.extraDirectDown;
        procDeltas.set(shortLabel, pAgg);
      }
    }
  }

  for (const id of seenMap.keys()) {
    if (!currentIds.has(id)) {
      seenMap.delete(id);
      killedConns.delete(`${sourceId}:${id}`);
    }
  }
  firstPollBySource.add(sourceId);

  return { tickProxyUp, tickProxyDown, tickDirectUp, tickDirectDown, formattedConns, procDeltas, domainDeltas, toAutoKill };
}

// Adapter 1: Clash Verge / Mihomo
async function pollClashSource(elapsedSec, nowDate) {
  const st = ensureSourceState('clash', 'Clash Verge');
  if (!config.clash.enabled) {
    st.connected = false;
    resetSourceTracking('clash');
    return null;
  }

  const env = discoverClashEnvironment();
  const candidates = activeClashEndpoint
    ? [activeClashEndpoint, ...env.endpoints.filter((e) => e !== activeClashEndpoint)]
    : env.endpoints;

  let data = null;
  for (const ep of candidates) {
    try {
      const res = await queryClashEndpoint(ep, 'GET', '/connections');
      if (res.statusCode === 200 && res.body) {
        data = JSON.parse(res.body);
        activeClashEndpoint = ep;
        st.detail = ep.type === 'pipe' ? 'Mihomo Pipe' : ep.url.replace(/^http:\/\//, '');
        break;
      }
    } catch {}
  }

  if (!data) {
    activeClashEndpoint = null;
    st.connected = false;
    st.proxyUpSpeed = 0; st.proxyDownSpeed = 0;
    st.directUpSpeed = 0; st.directDownSpeed = 0;
    st.activeConnections = [];
    resetSourceTracking('clash');
    return null;
  }

  const res = processClashConnections('clash', 'Clash Verge', data, elapsedSec, nowDate);
  st.connected = true;
  st.lastUpdated = formatNow(nowDate);
  st.proxyUpSpeed = Math.round(res.tickProxyUp / elapsedSec);
  st.proxyDownSpeed = Math.round(res.tickProxyDown / elapsedSec);
  st.directUpSpeed = Math.round(res.tickDirectUp / elapsedSec);
  st.directDownSpeed = Math.round(res.tickDirectDown / elapsedSec);
  st.activeConnections = res.formattedConns;
  st.speedHistory.push({
    t: `${pad2(nowDate.getHours())}:${pad2(nowDate.getMinutes())}:${pad2(nowDate.getSeconds())}`,
    proxyUp: st.proxyUpSpeed,
    proxyDown: st.proxyDownSpeed,
    totalUp: st.proxyUpSpeed + st.directUpSpeed,
    totalDown: st.proxyDownSpeed + st.directDownSpeed
  });
  if (st.speedHistory.length > 90) st.speedHistory.shift();

  return { sourceId: 'clash', ...res };
}

// Adapter 2: v2rayN (sing-box Clash API + Xray Metrics HTTP API, deduplicated)
async function pollV2rayNSource(elapsedSec, nowDate) {
  const st = ensureSourceState('v2rayn', 'v2rayN');
  if (!config.v2rayn.enabled) {
    st.connected = false;
    resetSourceTracking('v2rayn');
    prevXrayStats = null;
    return null;
  }

  let sbData = null;
  let xrData = null;

  const probes = [];
  if (config.v2rayn.singboxApiUrl) {
    const ep = { type: 'http', url: config.v2rayn.singboxApiUrl, secret: config.v2rayn.singboxSecret || '' };
    probes.push(
      queryClashEndpoint(ep, 'GET', '/connections')
        .then((r) => { if (r.statusCode === 200 && r.body) sbData = JSON.parse(r.body); })
        .catch(() => {})
    );
  }
  if (config.v2rayn.xrayMetricsUrl) {
    probes.push(
      requestHttp(config.v2rayn.xrayMetricsUrl, 'GET')
        .then((r) => { if (r.statusCode === 200 && r.body) xrData = JSON.parse(r.body); })
        .catch(() => {})
    );
  }
  await Promise.all(probes);

  if (!sbData && !xrData) {
    prevXrayStats = null;
    st.connected = false;
    st.detail = '';
    st.proxyUpSpeed = 0; st.proxyDownSpeed = 0;
    st.directUpSpeed = 0; st.directDownSpeed = 0;
    st.activeConnections = [];
    resetSourceTracking('v2rayn');
    return null;
  }

  let tickProxyUp = 0, tickProxyDown = 0, tickDirectUp = 0, tickDirectDown = 0;
  let formattedConns = [];
  let procDeltas = new Map();
  let domainDeltas = new Map();
  let toAutoKill = [];

  if (sbData) {
    const sbRes = processClashConnections('v2rayn', 'v2rayN', sbData, elapsedSec, nowDate, { ignoreCoreDirect: true });
    tickProxyUp = sbRes.tickProxyUp;
    tickProxyDown = sbRes.tickProxyDown;
    tickDirectUp = sbRes.tickDirectUp;
    tickDirectDown = sbRes.tickDirectDown;
    formattedConns = sbRes.formattedConns;
    procDeltas = sbRes.procDeltas;
    domainDeltas = sbRes.domainDeltas;
    toAutoKill = sbRes.toAutoKill;
  } else {
    resetSourceTracking('v2rayn');
  }

  if (xrData && xrData.stats && xrData.stats.outbound) {
    const ob = xrData.stats.outbound;
    const curXr = {
      proxyUp: Number(ob.proxy?.uplink || 0),
      proxyDown: Number(ob.proxy?.downlink || 0),
      directUp: Number(ob.direct?.uplink || 0),
      directDown: Number(ob.direct?.downlink || 0)
    };
    let dXrPUp = 0, dXrPDown = 0, dXrDUp = 0, dXrDDown = 0;
    if (prevXrayStats) {
      dXrPUp = curXr.proxyUp >= prevXrayStats.proxyUp ? (curXr.proxyUp - prevXrayStats.proxyUp) : curXr.proxyUp;
      dXrPDown = curXr.proxyDown >= prevXrayStats.proxyDown ? (curXr.proxyDown - prevXrayStats.proxyDown) : curXr.proxyDown;
      dXrDUp = curXr.directUp >= prevXrayStats.directUp ? (curXr.directUp - prevXrayStats.directUp) : curXr.directUp;
      dXrDDown = curXr.directDown >= prevXrayStats.directDown ? (curXr.directDown - prevXrayStats.directDown) : curXr.directDown;
    }
    prevXrayStats = curXr;

    if (sbData) {
      const extraPUp = Math.max(0, dXrPUp - tickProxyUp);
      const extraPDown = Math.max(0, dXrPDown - tickProxyDown);
      tickProxyUp += extraPUp;
      tickProxyDown += extraPDown;
      tickDirectUp += dXrDUp;
      tickDirectDown += dXrDDown;

      if (extraPUp > 0 || extraPDown > 0 || dXrDUp > 0 || dXrDDown > 0) {
        const pName = 'xray.exe (System Proxy)';
        const pAgg = procDeltas.get(pName) || { pUp: 0, pDown: 0, dUp: 0, dDown: 0 };
        pAgg.pUp += extraPUp; pAgg.pDown += extraPDown;
        pAgg.dUp += dXrDUp; pAgg.dDown += dXrDDown;
        procDeltas.set(pName, pAgg);
      }
    } else {
      tickProxyUp = dXrPUp;
      tickProxyDown = dXrPDown;
      tickDirectUp = dXrDUp;
      tickDirectDown = dXrDDown;

      if (dXrPUp > 0 || dXrPDown > 0 || dXrDUp > 0 || dXrDDown > 0) {
        procDeltas.set('xray.exe (v2rayN)', { pUp: dXrPUp, pDown: dXrPDown, dUp: dXrDUp, dDown: dXrDDown });
        domainDeltas.set('xray-outbound|||xray.exe (v2rayN)', {
          host: 'xray-outbound',
          procName: 'xray.exe (v2rayN)',
          pUp: dXrPUp, pDown: dXrPDown, dUp: dXrDUp, dDown: dXrDDown,
          chain: 'Xray Metrics'
        });
      }

      formattedConns.push({
        id: 'xray-summary',
        source: 'v2rayn',
        sourceName: 'v2rayN',
        host: 'Xray Proxy Outbound Total',
        port: '',
        network: 'tcp',
        process: 'xray.exe',
        processPath: '',
        isProxy: true,
        chain: 'Xray proxy outbound',
        upload: curXr.proxyUp,
        download: curXr.proxyDown,
        upSpeed: Math.round(dXrPUp / elapsedSec),
        downSpeed: Math.round(dXrPDown / elapsedSec),
        start: '',
        canClose: false
      });
      for (const cl of cachedXrayClients) {
        formattedConns.push({
          id: `xray-client-${cl.process}-${cl.localPort}`,
          source: 'v2rayn',
          sourceName: 'v2rayN',
          host: `127.0.0.1:${cl.remotePort}`,
          port: cl.remotePort,
          network: 'tcp',
          process: cl.process,
          processPath: '',
          isProxy: true,
          chain: 'Xray inbound client',
          upload: 0,
          download: 0,
          upSpeed: 0,
          downSpeed: 0,
          start: '',
          canClose: false
        });
      }
    }
  } else {
    prevXrayStats = null;
  }

  st.connected = true;
  st.detail = sbData && xrData ? 'sing-box + Xray' : sbData ? 'sing-box' : 'Xray';
  st.lastUpdated = formatNow(nowDate);
  st.proxyUpSpeed = Math.round(tickProxyUp / elapsedSec);
  st.proxyDownSpeed = Math.round(tickProxyDown / elapsedSec);
  st.directUpSpeed = Math.round(tickDirectUp / elapsedSec);
  st.directDownSpeed = Math.round(tickDirectDown / elapsedSec);
  st.activeConnections = formattedConns;
  st.speedHistory.push({
    t: `${pad2(nowDate.getHours())}:${pad2(nowDate.getMinutes())}:${pad2(nowDate.getSeconds())}`,
    proxyUp: st.proxyUpSpeed,
    proxyDown: st.proxyDownSpeed,
    totalUp: st.proxyUpSpeed + st.directUpSpeed,
    totalDown: st.proxyDownSpeed + st.directDownSpeed
  });
  if (st.speedHistory.length > 90) st.speedHistory.shift();

  return { sourceId: 'v2rayn', tickProxyUp, tickProxyDown, tickDirectUp, tickDirectDown, procDeltas, domainDeltas, toAutoKill };
}

// Adapter 3: User-added Custom Clash-API Endpoints
async function pollCustomEndpoints(elapsedSec, nowDate) {
  const results = [];
  const configuredIds = new Set();

  for (const item of config.customEndpoints) {
    if (!item || !item.url) continue;
    const sid = `custom:${item.id || item.name}`;
    configuredIds.add(sid);
    const st = ensureSourceState(sid, item.name || item.url);
    const ep = { type: 'http', url: item.url, secret: item.secret || '' };
    activeCustomEndpoints.set(sid, ep);

    try {
      const resp = await queryClashEndpoint(ep, 'GET', '/connections');
      if (resp.statusCode !== 200 || !resp.body) throw new Error('Non-200');
      const data = JSON.parse(resp.body);
      const res = processClashConnections(sid, st.name, data, elapsedSec, nowDate);
      st.connected = true;
      st.detail = item.url.replace(/^http:\/\//, '');
      st.lastUpdated = formatNow(nowDate);
      st.proxyUpSpeed = Math.round(res.tickProxyUp / elapsedSec);
      st.proxyDownSpeed = Math.round(res.tickProxyDown / elapsedSec);
      st.directUpSpeed = Math.round(res.tickDirectUp / elapsedSec);
      st.directDownSpeed = Math.round(res.tickDirectDown / elapsedSec);
      st.activeConnections = res.formattedConns;
      st.speedHistory.push({
        t: `${pad2(nowDate.getHours())}:${pad2(nowDate.getMinutes())}:${pad2(nowDate.getSeconds())}`,
        proxyUp: st.proxyUpSpeed,
        proxyDown: st.proxyDownSpeed,
        totalUp: st.proxyUpSpeed + st.directUpSpeed,
        totalDown: st.proxyDownSpeed + st.directDownSpeed
      });
      if (st.speedHistory.length > 90) st.speedHistory.shift();
      results.push({ sourceId: sid, ...res });
    } catch {
      st.connected = false;
      st.proxyUpSpeed = 0; st.proxyDownSpeed = 0;
      st.directUpSpeed = 0; st.directDownSpeed = 0;
      st.activeConnections = [];
      resetSourceTracking(sid);
    }
  }

  for (const key of sourceStates.keys()) {
    if (key.startsWith('custom:') && !configuredIds.has(key)) {
      sourceStates.delete(key);
      activeCustomEndpoints.delete(key);
      resetSourceTracking(key);
    }
  }
  return results;
}

// Adapter 4: System Physical NIC Direct Monitor (works even when NO proxy is running!)
function pollSystemNicSource(elapsedSec, nowDate, proxyResults, isWakeJump) {
  const st = ensureSourceState('system', 'System NIC', true);
  if (!config.systemMonitorEnabled) {
    st.connected = false;
    st.detail = '';
    st.directUpSpeed = 0;
    st.directDownSpeed = 0;
    st.activeConnections = [];
    prevNicStats = null;
    return null;
  }

  startSystemHelper();

  const sample = latestHelperSample;
  if (!sample || Date.now() - sample.receivedAt > 5000) {
    st.connected = false;
    st.detail = '';
    st.directUpSpeed = 0;
    st.directDownSpeed = 0;
    st.activeConnections = [];
    return null;
  }

  let nicUpDelta = 0;
  let nicDownDelta = 0;
  if (prevNicStats && !isWakeJump) {
    nicUpDelta = sample.sent >= prevNicStats.sent ? (sample.sent - prevNicStats.sent) : 0;
    nicDownDelta = sample.recv >= prevNicStats.recv ? (sample.recv - prevNicStats.recv) : 0;
  }
  prevNicStats = { sent: sample.sent, recv: sample.recv };

  let knownUp = 0;
  let knownDown = 0;
  const anyProxyOnline = proxyResults.length > 0;
  for (const r of proxyResults) {
    knownUp += r.tickProxyUp + r.tickDirectUp;
    knownDown += r.tickProxyDown + r.tickDirectDown;
  }

  const { directUp, directDown } = computeResidualDirect(
    nicUpDelta, nicDownDelta, knownUp, knownDown, anyProxyOnline
  );

  const procDeltas = new Map();
  const domainDeltas = new Map();
  if (directUp > 0 || directDown > 0) {
    procDeltas.set('System Direct (NIC)', { pUp: 0, pDown: 0, dUp: directUp, dDown: directDown });
  }

  const adapters = Array.isArray(sample.adapters) ? sample.adapters : [];
  const directConns = Array.isArray(sample.directConns) ? sample.directConns : [];
  const formattedConns = directConns.map((c) => ({
    id: `sys-${c.process}-${c.localPort}-${c.remoteIp}:${c.remotePort}`,
    source: 'system',
    sourceName: 'System NIC',
    host: c.remoteIp,
    port: c.remotePort || '',
    network: 'tcp',
    process: c.process,
    processPath: '',
    isProxy: false,
    chain: anyProxyOnline ? 'OS Direct' : 'Direct (NIC)',
    upload: 0,
    download: 0,
    upSpeed: 0,
    downSpeed: 0,
    start: '',
    canClose: false
  }));

  st.connected = true;
  st.detail = adapters.length > 0 ? adapters.join(', ') : 'Physical NIC';
  st.lastUpdated = formatNow(nowDate);
  st.proxyUpSpeed = 0;
  st.proxyDownSpeed = 0;
  st.directUpSpeed = Math.round(directUp / elapsedSec);
  st.directDownSpeed = Math.round(directDown / elapsedSec);
  st.activeConnections = formattedConns;
  st.speedHistory.push({
    t: `${pad2(nowDate.getHours())}:${pad2(nowDate.getMinutes())}:${pad2(nowDate.getSeconds())}`,
    proxyUp: 0,
    proxyDown: 0,
    totalUp: st.directUpSpeed,
    totalDown: st.directDownSpeed
  });
  if (st.speedHistory.length > 90) st.speedHistory.shift();

  return {
    sourceId: 'system',
    tickProxyUp: 0,
    tickProxyDown: 0,
    tickDirectUp: directUp,
    tickDirectDown: directDown,
    procDeltas,
    domainDeltas,
    toAutoKill: []
  };
}

// ============================================================
// Main Poll Loop (1-Second Precision Across Proxies + System NIC)
// ============================================================
let polling = false;
let lastPollTime = Date.now();

async function pollAllSources() {
  if (polling) return;
  polling = true;

  const nowMs = Date.now();
  const rawElapsedSec = (nowMs - lastPollTime) / 1000;
  const isWakeJump = rawElapsedSec > 10;
  const elapsedSec = isWakeJump ? 1.0 : Math.max(0.2, rawElapsedSec);
  lastPollTime = nowMs;

  const nowDate = new Date();
  const dateKey = getDateKey(nowDate);
  const hourKey = getHourKey(nowDate);

  try {
    const [clashRes, v2rayRes, customList] = await Promise.all([
      pollClashSource(elapsedSec, nowDate),
      pollV2rayNSource(elapsedSec, nowDate),
      pollCustomEndpoints(elapsedSec, nowDate)
    ]);

    const proxyResults = [clashRes, v2rayRes, ...customList].filter(Boolean);
    const systemRes = pollSystemNicSource(elapsedSec, nowDate, proxyResults, isWakeJump);
    const allRes = systemRes ? [...proxyResults, systemRes] : proxyResults;

    // Queue all deltas into write-behind memory buffer
    for (const r of allRes) {
      queueWriteDeltas(
        r.sourceId, dateKey, hourKey,
        r.tickProxyUp, r.tickProxyDown, r.tickDirectUp, r.tickDirectDown,
        r.procDeltas, r.domainDeltas
      );
    }

    // Execute night auto-kills across proxy sources
    for (const r of proxyResults) {
      for (const item of r.toAutoKill || []) {
        if (await closeConnectionBySource(item.sourceId, item.id)) {
          stmtInsertAlert.run(
            formatNow(),
            'night_autokill',
            `[${item.sourceName}] 夜间异常上传已自动熔断`,
            `已自动断开 ${item.procName} -> ${item.host}（已上传 ${formatBytes(item.up)}，触发夜间 ${config.nightKillSingleConnMB} MB 自动熔断）`,
            item.sourceId
          );
          sendWindowsAlert('夜间异常上传已自动熔断', `[${item.sourceName}] 已断开 ${item.procName} -> ${item.host}（${formatBytes(item.up)}）`);
        }
      }
    }

    // Combined speed across ALL online sources (proxies + system direct)
    let sumPUp = 0, sumPDown = 0, sumDUp = 0, sumDDown = 0;
    for (const st of sourceStates.values()) {
      if (!st.connected) continue;
      sumPUp += st.proxyUpSpeed;
      sumPDown += st.proxyDownSpeed;
      sumDUp += st.directUpSpeed;
      sumDDown += st.directDownSpeed;
    }

    combinedSpeedHistory.push({
      t: `${pad2(nowDate.getHours())}:${pad2(nowDate.getMinutes())}:${pad2(nowDate.getSeconds())}`,
      proxyUp: sumPUp,
      proxyDown: sumPDown,
      totalUp: sumPUp + sumDUp,
      totalDown: sumPDown + sumDDown
    });
    if (combinedSpeedHistory.length > 90) combinedSpeedHistory.shift();

    // Check combined hourly proxy traffic limit (DB + pending buffer)
    const hourlyLimitBytes = (config.hourlyLimitMB || 0) * 1024 * 1024;
    if (hourlyLimitBytes > 0) {
      const hourRow = db.prepare('SELECT COALESCE(SUM(proxy_up),0) AS pu, COALESCE(SUM(proxy_down),0) AS pd FROM hourly_stats_v2 WHERE hour_key = ?').get(hourKey);
      let pu = hourRow?.pu || 0;
      let pd = hourRow?.pd || 0;
      for (const h of pendingHourly.values()) {
        if (h.hourKey === hourKey) { pu += h.pUp; pd += h.pDown; }
      }
      const hourTotal = pu + pd;
      if (hourTotal >= hourlyLimitBytes) {
        triggerAlert(
          `hour:${hourKey}`,
          'hourly_limit',
          '单小时代理总流量超标告警',
          `当前时段 (${hourKey}) 全部代理流量已达 ${formatBytes(hourTotal)}（上传 ${formatBytes(pu)} / 下载 ${formatBytes(pd)}），超过阈值 ${config.hourlyLimitMB} MB`,
          'all'
        );
      }
    }

    // Sustained high proxy upload speed check
    const speedThreshBytes = (config.sustainedUploadSpeedKB || 0) * 1024;
    const durThreshMs = (config.sustainedUploadDurationSec || 120) * 1000;
    if (!isWakeJump && speedThreshBytes > 0 && sumPUp >= speedThreshBytes) {
      if (!highUploadStartMs) highUploadStartMs = nowMs;
      if (nowMs - highUploadStartMs >= durThreshMs) {
        triggerAlert(
          'sustained_upload',
          'sustained_upload',
          '代理持续高速上传告警',
          `代理上传速率已持续 ${Math.round((nowMs - highUploadStartMs) / 1000)} 秒高于 ${config.sustainedUploadSpeedKB} KB/s（当前 ${formatBytes(sumPUp)}/s），请排查是否存在偷跑`,
          'all'
        );
      }
    } else {
      highUploadStartMs = 0;
    }

    // Sustained high direct/system upload speed check (protects even without proxy!)
    const directThreshBytes = (config.directSustainedUploadSpeedKB || 0) * 1024;
    if (!isWakeJump && directThreshBytes > 0 && sumDUp >= directThreshBytes) {
      if (!highDirectUploadStartMs) highDirectUploadStartMs = nowMs;
      if (nowMs - highDirectUploadStartMs >= durThreshMs) {
        triggerAlert(
          'sustained_direct_upload',
          'sustained_direct_upload',
          '直连持续高速上传告警',
          `直连上传速率已持续 ${Math.round((nowMs - highDirectUploadStartMs) / 1000)} 秒高于 ${config.directSustainedUploadSpeedKB} KB/s（当前 ${formatBytes(sumDUp)}/s），请排查后台直连上传`,
          'system'
        );
      }
    } else {
      highDirectUploadStartMs = 0;
    }
  } catch (err) {
    console.error('[Poll] Error:', err.message);
  } finally {
    polling = false;
  }
}

startSystemHelper();
setInterval(pollAllSources, config.pollIntervalMs || 1000);
pollAllSources();

// ============================================================
// Multi-Source Query Builder (with live pending-buffer overlay)
// ============================================================
function buildDayData(dateKey, sourceFilter = 'all') {
  const isAll = sourceFilter === 'all';
  const rows = isAll
    ? db.prepare(`
        SELECT hour_key, SUM(proxy_up) AS proxy_up, SUM(proxy_down) AS proxy_down,
               SUM(direct_up) AS direct_up, SUM(direct_down) AS direct_down
        FROM hourly_stats_v2 WHERE hour_key LIKE ? GROUP BY hour_key ORDER BY hour_key ASC
      `).all(`${dateKey}%`)
    : db.prepare(`
        SELECT hour_key, proxy_up, proxy_down, direct_up, direct_down
        FROM hourly_stats_v2 WHERE source = ? AND hour_key LIKE ? ORDER BY hour_key ASC
      `).all(sourceFilter, `${dateKey}%`);

  const hourMap = new Map();
  for (const r of rows) {
    hourMap.set(r.hour_key, {
      proxy_up: r.proxy_up, proxy_down: r.proxy_down,
      direct_up: r.direct_up, direct_down: r.direct_down
    });
  }
  // Overlay unflushed in-memory hourly deltas for 1-second live UI precision
  for (const h of pendingHourly.values()) {
    if (!h.hourKey.startsWith(dateKey)) continue;
    if (!isAll && h.source !== sourceFilter) continue;
    const cur = hourMap.get(h.hourKey) || { proxy_up: 0, proxy_down: 0, direct_up: 0, direct_down: 0 };
    cur.proxy_up += h.pUp; cur.proxy_down += h.pDown;
    cur.direct_up += h.dUp; cur.direct_down += h.dDown;
    hourMap.set(h.hourKey, cur);
  }

  const hourly24 = [];
  let proxyUp = 0, proxyDown = 0, directUp = 0, directDown = 0;

  for (let h = 0; h < 24; h++) {
    const key = `${dateKey} ${pad2(h)}:00`;
    const row = hourMap.get(key) || { proxy_up: 0, proxy_down: 0, direct_up: 0, direct_down: 0 };
    proxyUp += row.proxy_up;
    proxyDown += row.proxy_down;
    directUp += row.direct_up;
    directDown += row.direct_down;
    hourly24.push({
      hour: `${pad2(h)}:00`,
      proxyUp: row.proxy_up,
      proxyDown: row.proxy_down,
      directUp: row.direct_up,
      directDown: row.direct_down
    });
  }

  const procRows = isAll
    ? db.prepare(`
        SELECT process_name, SUM(proxy_up) AS proxy_up, SUM(proxy_down) AS proxy_down,
               SUM(direct_up) AS direct_up, SUM(direct_down) AS direct_down
        FROM process_stats_v2 WHERE date_key = ?
        GROUP BY process_name
        ORDER BY (SUM(proxy_up) + SUM(proxy_down) + SUM(direct_up) + SUM(direct_down)) DESC
        LIMIT 80
      `).all(dateKey)
    : db.prepare(`
        SELECT process_name, proxy_up, proxy_down, direct_up, direct_down
        FROM process_stats_v2 WHERE source = ? AND date_key = ?
        ORDER BY (proxy_up + proxy_down + direct_up + direct_down) DESC
        LIMIT 80
      `).all(sourceFilter, dateKey);

  const procMap = new Map();
  for (const r of procRows) procMap.set(r.process_name, { ...r });
  for (const p of pendingProcess.values()) {
    if (p.dateKey !== dateKey) continue;
    if (!isAll && p.source !== sourceFilter) continue;
    const cur = procMap.get(p.procName) || { process_name: p.procName, proxy_up: 0, proxy_down: 0, direct_up: 0, direct_down: 0 };
    cur.proxy_up += p.pUp; cur.proxy_down += p.pDown;
    cur.direct_up += p.dUp; cur.direct_down += p.dDown;
    procMap.set(p.procName, cur);
  }
  const topProcesses = [...procMap.values()]
    .sort((a, b) => (b.proxy_up + b.proxy_down + b.direct_up + b.direct_down) - (a.proxy_up + a.proxy_down + a.direct_up + a.direct_down))
    .slice(0, 60);

  const domRows = isAll
    ? db.prepare(`
        SELECT domain, process_name, SUM(proxy_up) AS proxy_up, SUM(proxy_down) AS proxy_down,
               SUM(direct_up) AS direct_up, SUM(direct_down) AS direct_down, MAX(last_chain) AS last_chain
        FROM domain_stats_v2 WHERE date_key = ?
        GROUP BY domain, process_name
        ORDER BY (SUM(proxy_up) + SUM(proxy_down) + SUM(direct_up) + SUM(direct_down)) DESC
        LIMIT 120
      `).all(dateKey)
    : db.prepare(`
        SELECT domain, process_name, proxy_up, proxy_down, direct_up, direct_down, last_chain
        FROM domain_stats_v2 WHERE source = ? AND date_key = ?
        ORDER BY (proxy_up + proxy_down + direct_up + direct_down) DESC
        LIMIT 120
      `).all(sourceFilter, dateKey);

  const domMap = new Map();
  for (const r of domRows) domMap.set(`${r.domain}|||${r.process_name}`, { ...r });
  for (const d of pendingDomain.values()) {
    if (d.dateKey !== dateKey) continue;
    if (!isAll && d.source !== sourceFilter) continue;
    const k = `${d.host}|||${d.procName}`;
    const cur = domMap.get(k) || { domain: d.host, process_name: d.procName, proxy_up: 0, proxy_down: 0, direct_up: 0, direct_down: 0, last_chain: d.chain || '' };
    cur.proxy_up += d.pUp; cur.proxy_down += d.pDown;
    cur.direct_up += d.dUp; cur.direct_down += d.dDown;
    if (d.chain) cur.last_chain = d.chain;
    domMap.set(k, cur);
  }
  const topDomains = [...domMap.values()]
    .sort((a, b) => (b.proxy_up + b.proxy_down + b.direct_up + b.direct_down) - (a.proxy_up + a.proxy_down + a.direct_up + a.direct_down))
    .slice(0, 100);

  return {
    date: dateKey,
    summary: { proxyUp, proxyDown, directUp, directDown },
    hourly24,
    topProcesses,
    topDomains
  };
}

function getCachedHistory(sourceFilter) {
  const now = Date.now();
  const cached = historyCache.get(sourceFilter);
  if (cached && now - cached.fetchedAt < 15000) return cached;

  const isAll = sourceFilter === 'all';
  const allTimeRow = isAll
    ? db.prepare(`
        SELECT COALESCE(SUM(proxy_up),0) AS proxyUp, COALESCE(SUM(proxy_down),0) AS proxyDown,
               COALESCE(SUM(direct_up),0) AS directUp, COALESCE(SUM(direct_down),0) AS directDown,
               COUNT(DISTINCT substr(hour_key, 1, 10)) AS daysCount
        FROM hourly_stats_v2
      `).get()
    : db.prepare(`
        SELECT COALESCE(SUM(proxy_up),0) AS proxyUp, COALESCE(SUM(proxy_down),0) AS proxyDown,
               COALESCE(SUM(direct_up),0) AS directUp, COALESCE(SUM(direct_down),0) AS directDown,
               COUNT(DISTINCT substr(hour_key, 1, 10)) AS daysCount
        FROM hourly_stats_v2 WHERE source = ?
      `).get(sourceFilter);

  const dailyHistory = isAll
    ? db.prepare(`
        SELECT substr(hour_key, 1, 10) AS date,
               SUM(proxy_up) AS proxyUp, SUM(proxy_down) AS proxyDown,
               SUM(direct_up) AS directUp, SUM(direct_down) AS directDown
        FROM hourly_stats_v2
        GROUP BY substr(hour_key, 1, 10)
        ORDER BY date DESC LIMIT 60
      `).all()
    : db.prepare(`
        SELECT substr(hour_key, 1, 10) AS date,
               SUM(proxy_up) AS proxyUp, SUM(proxy_down) AS proxyDown,
               SUM(direct_up) AS directUp, SUM(direct_down) AS directDown
        FROM hourly_stats_v2 WHERE source = ?
        GROUP BY substr(hour_key, 1, 10)
        ORDER BY date DESC LIMIT 60
      `).all(sourceFilter);

  const entry = { fetchedAt: now, allTimeRow, dailyHistory };
  historyCache.set(sourceFilter, entry);
  return entry;
}

function buildOverview(selectedDate = null, selectedSource = 'all') {
  const todayKey = getDateKey();
  const targetDate = (selectedDate && /^\d{4}-\d{2}-\d{2}$/.test(selectedDate)) ? selectedDate : todayKey;
  const sourceFilter = selectedSource || 'all';
  const isAll = sourceFilter === 'all';
  const currentHourKey = getHourKey();
  const monthKey = getMonthKey();

  const todayData = buildDayData(todayKey, sourceFilter);
  const viewData = targetDate === todayKey ? todayData : buildDayData(targetDate, sourceFilter);

  const curHourRowBase = isAll
    ? db.prepare(`
        SELECT COALESCE(SUM(proxy_up),0) AS proxy_up, COALESCE(SUM(proxy_down),0) AS proxy_down,
               COALESCE(SUM(direct_up),0) AS direct_up, COALESCE(SUM(direct_down),0) AS direct_down
        FROM hourly_stats_v2 WHERE hour_key = ?
      `).get(currentHourKey)
    : (db.prepare(`
        SELECT proxy_up, proxy_down, direct_up, direct_down
        FROM hourly_stats_v2 WHERE source = ? AND hour_key = ?
      `).get(sourceFilter, currentHourKey) || { proxy_up: 0, proxy_down: 0, direct_up: 0, direct_down: 0 });

  const curHourRow = { ...curHourRowBase };
  for (const h of pendingHourly.values()) {
    if (h.hourKey !== currentHourKey) continue;
    if (!isAll && h.source !== sourceFilter) continue;
    curHourRow.proxy_up += h.pUp; curHourRow.proxy_down += h.pDown;
    curHourRow.direct_up += h.dUp; curHourRow.direct_down += h.dDown;
  }

  const monthRowBase = isAll
    ? db.prepare(`
        SELECT COALESCE(SUM(proxy_up),0) AS proxyUp, COALESCE(SUM(proxy_down),0) AS proxyDown,
               COALESCE(SUM(direct_up),0) AS directUp, COALESCE(SUM(direct_down),0) AS directDown
        FROM hourly_stats_v2 WHERE hour_key LIKE ?
      `).get(`${monthKey}%`)
    : db.prepare(`
        SELECT COALESCE(SUM(proxy_up),0) AS proxyUp, COALESCE(SUM(proxy_down),0) AS proxyDown,
               COALESCE(SUM(direct_up),0) AS directUp, COALESCE(SUM(direct_down),0) AS directDown
        FROM hourly_stats_v2 WHERE source = ? AND hour_key LIKE ?
      `).get(sourceFilter, `${monthKey}%`);

  const monthRow = { ...monthRowBase };
  for (const h of pendingHourly.values()) {
    if (!h.hourKey.startsWith(monthKey)) continue;
    if (!isAll && h.source !== sourceFilter) continue;
    monthRow.proxyUp += h.pUp; monthRow.proxyDown += h.pDown;
    monthRow.directUp += h.dUp; monthRow.directDown += h.dDown;
  }

  const hist = getCachedHistory(sourceFilter);
  const allTimeRow = { ...hist.allTimeRow };
  for (const h of pendingHourly.values()) {
    if (!isAll && h.source !== sourceFilter) continue;
    allTimeRow.proxyUp += h.pUp; allTimeRow.proxyDown += h.pDown;
    allTimeRow.directUp += h.dUp; allTimeRow.directDown += h.dDown;
  }

  const recentAlerts = isAll
    ? db.prepare('SELECT id, created_at, alert_type, title, message, source FROM alerts ORDER BY id DESC LIMIT 30').all()
    : db.prepare("SELECT id, created_at, alert_type, title, message, source FROM alerts WHERE source = ? OR source = 'all' ORDER BY id DESC LIMIT 30").all(sourceFilter);

  const todayBySourceRows = db.prepare(`
    SELECT source, SUM(proxy_up + proxy_down) AS proxyTotal, SUM(direct_up + direct_down) AS directTotal
    FROM hourly_stats_v2 WHERE hour_key LIKE ? GROUP BY source
  `).all(`${todayKey}%`);
  const todayProxyBySource = new Map();
  const todayDirectBySource = new Map();
  for (const r of todayBySourceRows) {
    todayProxyBySource.set(r.source, r.proxyTotal || 0);
    todayDirectBySource.set(r.source, r.directTotal || 0);
  }
  for (const h of pendingHourly.values()) {
    if (!h.hourKey.startsWith(todayKey)) continue;
    todayProxyBySource.set(h.source, (todayProxyBySource.get(h.source) || 0) + h.pUp + h.pDown);
    todayDirectBySource.set(h.source, (todayDirectBySource.get(h.source) || 0) + h.dUp + h.dDown);
  }

  const sources = [];
  for (const st of sourceStates.values()) {
    sources.push({
      id: st.id,
      name: st.name,
      isSystem: !!st.isSystem,
      detail: st.detail,
      connected: st.connected,
      lastUpdated: st.lastUpdated,
      proxyUpSpeed: st.proxyUpSpeed,
      proxyDownSpeed: st.proxyDownSpeed,
      directUpSpeed: st.directUpSpeed,
      directDownSpeed: st.directDownSpeed,
      todayProxy: todayProxyBySource.get(st.id) || 0,
      todayDirect: todayDirectBySource.get(st.id) || 0,
      connCount: st.activeConnections.length
    });
  }

  let liveProxyUp = 0, liveProxyDown = 0, liveDirectUp = 0, liveDirectDown = 0;
  let anyConnected = false;
  let anyProxyConnected = false;
  let latestUpdate = null;
  let speedHistory = combinedSpeedHistory;

  if (isAll) {
    for (const st of sourceStates.values()) {
      if (st.connected) {
        anyConnected = true;
        if (!st.isSystem) anyProxyConnected = true;
        liveProxyUp += st.proxyUpSpeed;
        liveProxyDown += st.proxyDownSpeed;
        liveDirectUp += st.directUpSpeed;
        liveDirectDown += st.directDownSpeed;
        if (!latestUpdate || (st.lastUpdated && st.lastUpdated > latestUpdate)) latestUpdate = st.lastUpdated;
      }
    }
  } else {
    const st = sourceStates.get(sourceFilter);
    if (st) {
      anyConnected = st.connected;
      anyProxyConnected = st.connected && !st.isSystem;
      liveProxyUp = st.proxyUpSpeed;
      liveProxyDown = st.proxyDownSpeed;
      liveDirectUp = st.directUpSpeed;
      liveDirectDown = st.directDownSpeed;
      latestUpdate = st.lastUpdated;
      speedHistory = st.speedHistory;
    }
  }

  return {
    sources,
    selectedSource: sourceFilter,
    live: {
      connected: anyConnected,
      anyProxyConnected,
      lastUpdated: latestUpdate,
      proxyUpSpeed: liveProxyUp,
      proxyDownSpeed: liveProxyDown,
      directUpSpeed: liveDirectUp,
      directDownSpeed: liveDirectDown,
      activeConnections: getAllActiveConnections(sourceFilter),
      speedHistory
    },
    today: {
      date: todayKey,
      ...todayData.summary,
      currentHourProxyUp: curHourRow.proxy_up,
      currentHourProxyDown: curHourRow.proxy_down,
      currentHourDirectUp: curHourRow.direct_up,
      currentHourDirectDown: curHourRow.direct_down
    },
    viewDate: targetDate,
    viewSummary: viewData.summary,
    hourly24: viewData.hourly24,
    topProcesses: viewData.topProcesses,
    topDomains: viewData.topDomains,
    month: { month: monthKey, ...monthRow },
    allTime: allTimeRow,
    subscription: getSubscriptionInfo(),
    clashDetectedDir: discoverClashEnvironment().dir,
    dailyHistory: hist.dailyHistory,
    recentAlerts,
    customRules: readCustomRules(),
    config: {
      systemMonitorEnabled: config.systemMonitorEnabled,
      hourlyLimitMB: config.hourlyLimitMB,
      singleConnUploadLimitMB: config.singleConnUploadLimitMB,
      sustainedUploadSpeedKB: config.sustainedUploadSpeedKB,
      sustainedUploadDurationSec: config.sustainedUploadDurationSec,
      directSustainedUploadSpeedKB: config.directSustainedUploadSpeedKB,
      nightAutoKillEnabled: config.nightAutoKillEnabled,
      nightStartHour: config.nightStartHour,
      nightEndHour: config.nightEndHour,
      nightKillSingleConnMB: config.nightKillSingleConnMB,
      nightKillWhitelist: config.nightKillWhitelist,
      alertCooldownMin: config.alertCooldownMin,
      enableDesktopAlert: config.enableDesktopAlert,
      v2rayn: config.v2rayn,
      customEndpoints: config.customEndpoints
    }
  };
}

// ============================================================
// HTTP Server & API Routes
// ============================================================
function sendJson(res, status, obj) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}

function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
  });
}

const server = http.createServer(async (req, res) => {
  const urlObj = new URL(req.url, `http://127.0.0.1:${config.port}`);
  const pathname = urlObj.pathname;

  if (req.method === 'GET' && pathname === '/api/overview') {
    const dateParam = urlObj.searchParams.get('date');
    const sourceParam = urlObj.searchParams.get('source') || 'all';
    return sendJson(res, 200, buildOverview(dateParam, sourceParam));
  }

  if (req.method === 'POST' && pathname === '/api/connections/close') {
    try {
      const body = JSON.parse(await readBody(req));
      const ok = await closeConnectionBySource(body.source || 'clash', body.id);
      return sendJson(res, ok ? 200 : 500, { ok });
    } catch (err) {
      return sendJson(res, 400, { ok: false, error: err.message });
    }
  }

  if (req.method === 'POST' && pathname.startsWith('/api/connections/') && pathname.endsWith('/close')) {
    const connId = decodeURIComponent(pathname.slice('/api/connections/'.length, -'/close'.length));
    const ok = await closeConnectionBySource('clash', connId);
    return sendJson(res, ok ? 200 : 500, { ok });
  }

  if (req.method === 'GET' && pathname === '/api/rules/custom') {
    return sendJson(res, 200, { ok: true, rules: readCustomRules() });
  }

  if (req.method === 'POST' && pathname === '/api/rules/custom') {
    try {
      const body = JSON.parse(await readBody(req));
      const rule = String(body.rule || '').trim();
      if (!RULE_REGEX.test(rule)) {
        return sendJson(res, 400, { ok: false, error: '规则格式无效，示例: DOMAIN,example.com,REJECT 或 PROCESS-NAME,foo.exe,DIRECT' });
      }
      const existing = readCustomRules();
      const targetKey = rule.split(',').slice(0, 2).join(',');
      const updated = [rule, ...existing.filter((r) => r.split(',').slice(0, 2).join(',') !== targetKey)];
      const result = await applyCustomRules(updated, rule);
      return sendJson(res, 200, { ok: true, rules: updated, ...result });
    } catch (err) {
      return sendJson(res, 500, { ok: false, error: err.message });
    }
  }

  if (req.method === 'DELETE' && pathname === '/api/rules/custom') {
    try {
      const body = JSON.parse(await readBody(req));
      const rule = String(body.rule || '').trim();
      const existing = readCustomRules();
      const updated = existing.filter((r) => r !== rule);
      const result = await applyCustomRules(updated, null);
      return sendJson(res, 200, { ok: true, rules: updated, ...result });
    } catch (err) {
      return sendJson(res, 500, { ok: false, error: err.message });
    }
  }

  if (req.method === 'POST' && pathname === '/api/config') {
    try {
      const body = JSON.parse(await readBody(req));
      const numFields = [
        'hourlyLimitMB', 'singleConnUploadLimitMB',
        'sustainedUploadSpeedKB', 'sustainedUploadDurationSec',
        'directSustainedUploadSpeedKB',
        'nightStartHour', 'nightEndHour', 'nightKillSingleConnMB', 'alertCooldownMin'
      ];
      for (const f of numFields) {
        if (typeof body[f] === 'number' && !Number.isNaN(body[f]) && body[f] >= 0) config[f] = body[f];
      }
      if (typeof body.enableDesktopAlert === 'boolean') config.enableDesktopAlert = body.enableDesktopAlert;
      if (typeof body.nightAutoKillEnabled === 'boolean') config.nightAutoKillEnabled = body.nightAutoKillEnabled;
      if (typeof body.systemMonitorEnabled === 'boolean') {
        config.systemMonitorEnabled = body.systemMonitorEnabled;
        if (config.systemMonitorEnabled) startSystemHelper();
        else stopSystemHelper();
      }
      if (Array.isArray(body.nightKillWhitelist)) {
        config.nightKillWhitelist = body.nightKillWhitelist.map((s) => String(s || '').trim()).filter(Boolean);
      }
      if (body.v2rayn && typeof body.v2rayn === 'object') {
        config.v2rayn = { ...config.v2rayn, ...body.v2rayn };
      }
      if (Array.isArray(body.customEndpoints)) {
        config.customEndpoints = body.customEndpoints.filter((e) => e && e.name && e.url);
      }
      saveConfig();
      return sendJson(res, 200, { ok: true, config });
    } catch (err) {
      return sendJson(res, 400, { ok: false, error: err.message });
    }
  }

  if (req.method === 'POST' && pathname === '/api/alerts/test') {
    const msg = `测试成功！单小时阈值 ${config.hourlyLimitMB} MB / 单连接上传 ${config.singleConnUploadLimitMB} MB / 夜间熔断 ${config.nightAutoKillEnabled ? '开' : '关'}`;
    stmtInsertAlert.run(formatNow(), 'test', '代理流量监控测试通知', msg, 'all');
    sendWindowsAlert('代理流量监控测试通知', msg);
    return sendJson(res, 200, { ok: true });
  }

  if (req.method === 'POST' && pathname === '/api/alerts/clear') {
    db.exec('DELETE FROM alerts');
    return sendJson(res, 200, { ok: true });
  }

  // Static files with strict path boundary check
  const relPath = pathname === '/' ? 'index.html' : pathname.replace(/^\/+/, '');
  const filePath = path.resolve(PUBLIC_DIR, relPath);
  if (filePath !== PUBLIC_DIR && !filePath.startsWith(PUBLIC_DIR + path.sep)) {
    res.writeHead(403);
    return res.end('Forbidden');
  }
  if (fs.existsSync(filePath) && fs.statSync(filePath).isFile()) {
    const ext = path.extname(filePath);
    const mime = ext === '.html' ? 'text/html; charset=utf-8'
      : ext === '.js' ? 'application/javascript; charset=utf-8'
      : ext === '.css' ? 'text/css; charset=utf-8'
      : 'application/octet-stream';
    res.writeHead(200, { 'Content-Type': mime });
    return fs.createReadStream(filePath).pipe(res);
  }
  res.writeHead(404);
  res.end('Not Found');
});

function gracefulShutdown() {
  if (isShuttingDown) return;
  isShuttingDown = true;
  flushPendingWrites();
  stopSystemHelper();
  try { server.close(); } catch {}
  process.exit(0);
}

process.on('SIGINT', gracefulShutdown);
process.on('SIGTERM', gracefulShutdown);
process.on('beforeExit', () => { flushPendingWrites(); stopSystemHelper(); });

server.listen(config.port, '127.0.0.1', () => {
  const env = discoverClashEnvironment(true);
  console.log(`Proxy Traffic Monitor v4 (Multi-Proxy + System NIC) running at http://127.0.0.1:${config.port}`);
  console.log(`Auto-detected Clash dir: ${env.dir || 'None'}`);
});
