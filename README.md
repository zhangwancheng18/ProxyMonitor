# ProxyMonitor

**English** | [简体中文](./README.zh-CN.md) | [Migration & Setup Guide](./MIGRATION_GUIDE.md)

A **zero-dependency, local-only multi-proxy & full-system traffic real-time monitor** for Windows built with Node.js built-in modules (`node:sqlite`) and a tiny 10 KB resident native Win32 helper. Works **with or without any proxy running**, requires no `npm install`, no admin privileges, and keeps all data strictly offline.

## Features

- **Works With or Without a Proxy (`System NIC` Direct Monitor)**
  - Monitors real physical NICs (Wi-Fi / Ethernet) via a lightweight resident helper (`helper/net_helper.cs`, auto-compiled with built-in `.NET Framework 4.x`, zero PowerShell CPU spikes) and lists active direct TCP connections (`GetExtendedTcpTable`) without admin privileges.
  - **Smart Anti-Double-Counting**: When a proxy (Clash / v2rayN) is active, subtracts proxy-accounted traffic (with ~4% TLS encapsulation margin) so only uncaptured native direct traffic is credited to `System NIC`. When all proxies are off, 100% of physical NIC traffic is tracked seamlessly.
- **Multi-Proxy Auto-Discovery & Short-Lived Calibration**
  - **Clash / Mihomo family**: Auto-detects Clash Verge, Clash Verge Rev, Mihomo Party, Clash Nyanpasu, and FlClash config directories, Named Pipes, HTTP controllers, and secrets via `%APPDATA%`.
  - **v2rayN (sing-box + Xray)**: Connects to sing-box Clash API (`127.0.0.1:10814`) and Xray Metrics (`127.0.0.1:10812/debug/vars`), with smart TUN + Xray deduplication.
  - **Short-Lived Connection Calibration**: Reconciles per-connection deltas against Clash API top-level `uploadTotal` / `downloadTotal` counters so sub-second requests and closed tail bytes are never dropped.
  - **Custom Clash API endpoints**: Add any other Clash-compatible client (e.g., Nekoray, Hiddify) right from Settings.
- **High-Efficiency Storage & Real-Time UI**
  - **English / 中文** bilingual toggle and **Dark / Light** theme switcher built into the top bar.
  - 8-second in-memory write-behind SQLite batching (cuts disk writes by ~85%) with live in-memory overlay for 1-second UI precision and dedicated date/hour indexes.
  - Clean disconnect state reset & sleep/wake jump protection prevent false rate spikes.
- **Traffic Guard, Direct Upload Alerts & Night Whitelist**
  - Hourly proxy quota alerts, single-connection upload alerts, proxy & direct sustained high-speed upload alerts, and **Night Auto-Kill** with a configurable **process/domain whitelist** (e.g., `git.exe`, `scp.exe`, `rsync.exe`, `onedrive.exe`).
  - One-click **Close Connection**, plus persistent **Clash Custom Pinned Rules** (`DOMAIN`, `DOMAIN-SUFFIX`, `PROCESS-NAME` → `REJECT` / `DIRECT`) written to `profiles/Script.js` with hot-reload.

## Requirements

- **OS**: Windows 10 / Windows 11
- **Node.js**: **v22.5+** (Node.js 24 LTS recommended, uses built-in `node:sqlite`)

## Quick Start

1. Double-click `start_monitor.bat` (or `start_silent.vbs` to run silently in the background with no terminal window).
2. Open `http://127.0.0.1:17897` in your browser.
3. To stop the background service, double-click `stop_monitor.bat`.
4. Run unit tests: `node tests/test_metrics.js`.
