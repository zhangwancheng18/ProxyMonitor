# ProxyMonitor

**English** | [简体中文](./README.zh-CN.md) | [Migration & Setup Guide](./MIGRATION_GUIDE.md)

A **zero-dependency, local-only multi-proxy & total traffic real-time monitor** for Windows built purely with Node.js built-in modules and `node:sqlite`. No `npm install`, no admin privileges required, and full offline privacy.

## Features

- **Multi-Proxy Auto-Discovery & Deduplication**
  - **Clash / Mihomo family**: Auto-detects Clash Verge, Clash Verge Rev, Mihomo Party, Clash Nyanpasu, and FlClash config directories, Named Pipes, HTTP controllers, and secrets via `%APPDATA%`.
  - **v2rayN (sing-box + Xray)**: Connects to sing-box Clash API (`127.0.0.1:10814`) and Xray Metrics (`127.0.0.1:10812/debug/vars`), with smart deduplication when TUN + Xray run together.
  - **Custom Clash API endpoints**: Add any other Clash-compatible client (e.g., Nekoray, Hiddify) right from Settings.
- **Real-Time Traffic Visualization (1s Precision)**
  - **English / 中文** bilingual toggle and **Dark / Light** theme switcher built into the top bar.
  - Live 90-second speed curve (Proxy Only vs. Total Speed) and 24-hour stacked traffic bar chart.
  - Per-connection, per-process, and per-domain traffic rankings with instant search, date drill-down, and historical SQLite persistence.
- **Traffic Guard & One-Click Control**
  - Configurable hourly proxy quota alerts, single-connection upload alerts, sustained high-speed upload detection, and **Night Auto-Kill** to automatically terminate runaway upload connections overnight.
  - One-click **Close Connection**, plus persistent **Clash Custom Pinned Rules** (`DOMAIN`, `DOMAIN-SUFFIX`, `PROCESS-NAME` → `REJECT` / `DIRECT`) written to `profiles/Script.js` with hot-reload.

## Requirements

- **OS**: Windows 10 / Windows 11
- **Node.js**: **v22.5+** (Node.js 24 LTS recommended, uses built-in `node:sqlite`)

## Quick Start

1. Make sure your proxy client (Clash Verge / Mihomo / v2rayN) is running.
2. Double-click `start_monitor.bat` (or `start_silent.vbs` to run silently in the background with no terminal window).
3. Open `http://127.0.0.1:17897` in your browser.
4. To stop the background service, double-click `stop_monitor.bat`.

## Configuration

Edit `config.json` or use the in-app **Settings** modal (changes take effect immediately):
- `port`: Local web UI port (default `17897`, bound to loopback).
- `hourlyLimitMB` / `singleConnUploadLimitMB` / `sustainedUploadSpeedKB`: Alert thresholds (`0` to disable).
- `nightAutoKillEnabled`, `nightStartHour`, `nightEndHour`, `nightKillSingleConnMB`: Nighttime abnormal upload protection.
- Historical traffic data is stored locally in `data/traffic.db` (excluded from Git via `.gitignore`).
