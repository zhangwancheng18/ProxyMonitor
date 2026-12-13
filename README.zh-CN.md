# ProxyMonitor · 多代理与总流量实时监控面板

[English](./README.md) | **简体中文** | [迁移与安装指南](./MIGRATION_GUIDE.md)

基于 Node.js 内置模块与 `node:sqlite` 构建的 **零第三方依赖、免管理员权限、纯本地离线运行** 的多代理与总流量实时监控控制台。拷贝至任意 Windows 电脑即可开箱即用。

## 核心特性

- **多代理自动发现与智能去重**
  - **Clash / Mihomo 系**：自动识别 `%APPDATA%` 下的 Clash Verge / Clash Verge Rev / Mihomo Party / Clash Nyanpasu / FlClash 配置目录、命名管道（Named Pipe）、HTTP 控制器与密钥。
  - **v2rayN（sing-box + Xray 双内核）**：自动对接 sing-box Clash API（`127.0.0.1:10814`）与 Xray Metrics（`127.0.0.1:10812/debug/vars`），串联模式下自动去重。
  - **自定义 Clash API**：支持在网页设置中添加 Nekoray、Hiddify 等其他兼容接口。
- **秒级实时监控与历史下钻**
  - 顶栏支持 **中文 / English 双语切换** 与 **浅色 / 深色双主题切换**。
  - 提供近 90 秒实时速率曲线、24 小时流量分布柱状图、实时活跃连接表、进程排行、域名排行与每日历史下钻统计。
- **异常上传告警与夜间自动熔断**
  - 支持单小时代理流量上限、单连接上传告警、持续高速上传监测与 Windows 桌面弹窗通知。
  - 支持**夜间异常上传自动断开连接**，以及一键断开连接、写入永久置顶 Clash 自定义规则（`REJECT` / `DIRECT`）并热重载内核。

## 环境要求与快速启动

- **系统**：Windows 10 / Windows 11
- **Node.js**：**≥ 22.5**（推荐 Node.js 24 LTS）
- **前台启动**：双击 `start_monitor.bat`，浏览器打开 `http://127.0.0.1:17897`
- **后台静默启动**：双击 `start_silent.vbs`
- **停止服务**：双击 `stop_monitor.bat`

更多迁移与开机自启配置细节请参阅 [MIGRATION_GUIDE.md](./MIGRATION_GUIDE.md)。
