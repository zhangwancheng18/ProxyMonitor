'use strict';

/**
 * Pure, testable traffic calculation helpers for ProxyMonitor.
 */

/**
 * Compute uncaptured native system direct traffic from physical NIC deltas
 * while avoiding double-counting traffic already observed by online proxy cores.
 *
 * @param {number} nicUpDelta - Physical NIC bytes sent delta
 * @param {number} nicDownDelta - Physical NIC bytes received delta
 * @param {number} knownUpDelta - Total bytes sent already accounted by online proxies (proxy + proxy-direct)
 * @param {number} knownDownDelta - Total bytes received already accounted by online proxies
 * @param {boolean} anyProxyOnline - Whether any proxy adapter is currently connected
 * @param {object} [opts]
 * @param {number} [opts.overheadRatio=0.04] - Estimated TLS/proxy encapsulation overhead when proxy is active
 * @param {number} [opts.noiseFloorBytes=2048] - Small residual noise threshold ignored when proxy carries substantial traffic
 */
function computeResidualDirect(nicUpDelta, nicDownDelta, knownUpDelta, knownDownDelta, anyProxyOnline, opts = {}) {
  const nUp = Math.max(0, Number(nicUpDelta) || 0);
  const nDown = Math.max(0, Number(nicDownDelta) || 0);
  if (!anyProxyOnline) {
    return { directUp: nUp, directDown: nDown };
  }

  const overhead = typeof opts.overheadRatio === 'number' ? opts.overheadRatio : 0.04;
  const noiseFloor = typeof opts.noiseFloorBytes === 'number' ? opts.noiseFloorBytes : 2048;
  const kUp = Math.max(0, Number(knownUpDelta) || 0);
  const kDown = Math.max(0, Number(knownDownDelta) || 0);

  let directUp = kUp > 0 ? Math.max(0, Math.round(nUp - kUp * (1 + overhead))) : nUp;
  let directDown = kDown > 0 ? Math.max(0, Math.round(nDown - kDown * (1 + overhead))) : nDown;

  // Suppress tiny encryption/ACK jitter when proxy moved significant traffic in the same tick
  if (kUp > 32768 && directUp < noiseFloor) directUp = 0;
  if (kDown > 32768 && directDown < noiseFloor) directDown = 0;

  return { directUp, directDown };
}

/**
 * Calibrate missed short-lived / tail connection bytes using Clash API's top-level
 * uploadTotal / downloadTotal cumulative counters.
 *
 * @param {number} totalUpDelta - Top-level uploadTotal delta
 * @param {number} totalDownDelta - Top-level downloadTotal delta
 * @param {number} connProxyUp - Sum of active proxy connection upload deltas
 * @param {number} connProxyDown - Sum of active proxy connection download deltas
 * @param {number} connDirectUp - Sum of active direct connection upload deltas
 * @param {number} connDirectDown - Sum of active direct connection download deltas
 * @param {number} recentProxyShare - Rolling proxy share ratio in [0, 1]
 */
function computeShortLivedCalibration(
  totalUpDelta,
  totalDownDelta,
  connProxyUp,
  connProxyDown,
  connDirectUp,
  connDirectDown,
  recentProxyShare = 0.5
) {
  const connUp = Math.max(0, connProxyUp) + Math.max(0, connDirectUp);
  const connDown = Math.max(0, connProxyDown) + Math.max(0, connDirectDown);

  const missingUp = Math.max(0, (Number(totalUpDelta) || 0) - connUp);
  const missingDown = Math.max(0, (Number(totalDownDelta) || 0) - connDown);

  // Determine proxy share: prefer current tick's active ratio if non-trivial, else fallback to rolling share
  const tickTotal = connUp + connDown;
  const tickProxy = Math.max(0, connProxyUp) + Math.max(0, connProxyDown);
  let share = typeof recentProxyShare === 'number' ? Math.max(0, Math.min(1, recentProxyShare)) : 0.5;
  if (tickTotal >= 1024) {
    share = tickProxy / tickTotal;
  }

  const extraProxyUp = Math.round(missingUp * share);
  const extraDirectUp = missingUp - extraProxyUp;
  const extraProxyDown = Math.round(missingDown * share);
  const extraDirectDown = missingDown - extraProxyDown;

  // Updated EMA proxy share for future ticks
  const nextShare = tickTotal >= 1024 ? (recentProxyShare * 0.7 + share * 0.3) : recentProxyShare;

  return {
    extraProxyUp,
    extraProxyDown,
    extraDirectUp,
    extraDirectDown,
    nextProxyShare: Math.max(0, Math.min(1, nextShare))
  };
}

/**
 * Check whether a process name or destination host matches the night auto-kill whitelist.
 */
function isNightKillWhitelisted(procName, host, whitelist) {
  if (!Array.isArray(whitelist) || whitelist.length === 0) return false;
  const p = String(procName || '').toLowerCase().trim();
  const h = String(host || '').toLowerCase().trim();
  for (const raw of whitelist) {
    const entry = String(raw || '').toLowerCase().trim();
    if (!entry) continue;
    if (p === entry || p.includes(entry) || h === entry || h.endsWith('.' + entry) || h.includes(entry)) {
      return true;
    }
  }
  return false;
}

module.exports = {
  computeResidualDirect,
  computeShortLivedCalibration,
  isNightKillWhitelisted
};
