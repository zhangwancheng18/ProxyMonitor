'use strict';

const assert = require('node:assert/strict');
const {
  computeResidualDirect,
  computeShortLivedCalibration,
  isNightKillWhitelisted
} = require('../lib/metrics');

// 1. No proxy online -> 100% of physical NIC traffic counted as System Direct
{
  const r = computeResidualDirect(50000, 120000, 0, 0, false);
  assert.equal(r.directUp, 50000);
  assert.equal(r.directDown, 120000);
}

// 2. TUN mode (proxy accounts for ~all traffic, NIC includes ~3% TLS overhead) -> residual is 0 (no double counting)
{
  const r = computeResidualDirect(103000, 515000, 100000, 500000, true);
  assert.equal(r.directUp, 0);
  assert.equal(r.directDown, 0);
}

// 3. System-proxy mode (proxy accounts for 100KB, plus 400KB native direct download) -> residual captures ~400KB
{
  const r = computeResidualDirect(104000, 504000, 100000, 100000, true);
  assert.equal(r.directUp, 0);
  assert.equal(r.directDown, 400000);
}

// 4. Tiny encryption noise floor (< 2KB when proxy moved > 32KB) is suppressed to 0
{
  const r = computeResidualDirect(105500, 105500, 100000, 100000, true);
  assert.equal(r.directUp, 0);
  assert.equal(r.directDown, 0);
}

// 5. Short-lived connection calibration: top-level total delta > active conn deltas
{
  const c = computeShortLivedCalibration(
    10000, 50000,  // top-level uploadTotal / downloadTotal deltas
    2000, 10000,   // active proxy conn deltas (20% of 12KB? wait: 12KB proxy vs 0KB direct -> 100% proxy)
    0, 0,
    0.5
  );
  assert.equal(c.extraProxyUp, 8000);
  assert.equal(c.extraDirectUp, 0);
  assert.equal(c.extraProxyDown, 40000);
  assert.equal(c.extraDirectDown, 0);
  assert.ok(c.nextProxyShare > 0.5);
}

// 6. Short-lived calibration with mixed 50/50 active traffic
{
  const c = computeShortLivedCalibration(
    4000, 4000,
    1000, 1000,
    1000, 1000,
    0.8
  );
  assert.equal(c.extraProxyUp, 1000);
  assert.equal(c.extraDirectUp, 1000);
  assert.equal(c.extraProxyDown, 1000);
  assert.equal(c.extraDirectDown, 1000);
}

// 7. Night auto-kill whitelist matching
{
  const wl = ['git.exe', 'scp.exe', 'github.com'];
  assert.equal(isNightKillWhitelisted('git.exe', '140.82.121.4', wl), true);
  assert.equal(isNightKillWhitelisted('GIT.EXE', 'example.com', wl), true);
  assert.equal(isNightKillWhitelisted('chrome.exe', 'uploads.github.com', wl), true);
  assert.equal(isNightKillWhitelisted('unknown_miner.exe', 'evil.net', wl), false);
  assert.equal(isNightKillWhitelisted('git.exe', 'github.com', []), false);
}

console.log('All ProxyMonitor metrics unit tests passed (7/7 groups).');
