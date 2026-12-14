# ProxyMonitor · 多代理与全机总流量实时监控面板

[English](./README.md) | **简体中文** | [迁移与安装指南](./MIGRATION_GUIDE.md)

基于 Node.js 内置模块（`node:sqlite`）与 10 KB 常驻轻量 Win32 辅助进程构建的 **零第三方依赖、免管理员权限、纯本地离线运行** 的多代理与全机总流量实时监控控制台。**无论是否开启代理，均可持续监控全机真实流量**，拷贝至任意 Windows 电脑即可开箱即用。

## 核心特性

- **不开代理也能监控（`System NIC` 物理网卡直连监控）**
  - 通过常驻轻量原生辅助程序（`helper/net_helper.cs`，首次运行自动调用系统自带 `.NET` 编译，免管理员且无周期性 PowerShell CPU 尖峰）采集真实物理网卡（Wi-Fi / 有线）流量与活跃直连 TCP 进程列表。
  - **智能防重复统计**：开启代理时自动扣除代理内核已统计流量（并吸收约 4% 加密封装开销），仅补录绕过代理的原生直连流量；关闭所有代理时自动以 100% 物理网卡流量持续记录。
- **多代理自动发现 + 短命连接总量校准**
  - **Clash / Mihomo 系**：自动识别 `%APPDATA%` 下的 Clash Verge / Clash Verge Rev / Mihomo Party / Clash Nyanpasu / FlClash 配置目录、命名管道（Named Pipe）、HTTP 控制器与密钥。
  - **v2rayN（sing-box + Xray 双内核）**：自动对接 sing-box Clash API 与 Xray Metrics，串联模式下自动去重。
  - **短命连接校准**：结合 Clash `/connections` 顶层 `uploadTotal` / `downloadTotal` 累计计数器自动校准，不再漏计耗时不足 1 秒的短连接与关闭尾部流量。
- **高性能持久化与双语实时界面**
  - 顶栏支持 **中文 / English 双语切换** 与 **浅色 / 深色双主题切换**；无代理在线时自动切换为总流量/直连视图。
  - 采用 **8 秒内存聚合批量写盘**（减少约 85% 磁盘事务）+ 查询索引优化 + 实时内存叠加，兼具低磁盘损耗与 1 秒级界面刷新；断线自动重置状态并防休眠唤醒假尖峰。
- **异常上传告警与夜间熔断白名单**
  - 支持单小时代理上限、单连接上传告警、**代理与直连持续高速上传双重告警**以及 Windows 桌面通知。
  - 支持夜间异常上传自动熔断，并内置可自定义**进程/域名白名单**（如 `git.exe`、`scp.exe`、`rsync.exe`、`onedrive.exe`），防止误杀正常上传；支持一键断开连接与永久置顶 Clash 自定义规则热重载。

## 环境要求与快速启动

- **系统**：Windows 10 / Windows 11
- **Node.js**：**≥ 22.5**（推荐 Node.js 24 LTS）
- **前台启动**：双击 `start_monitor.bat`，浏览器打开 `http://127.0.0.1:17897`
- **后台静默启动**：双击 `start_silent.vbs`
- **停止服务**：双击 `stop_monitor.bat`
- **运行单元测试**：`node tests/test_metrics.js`

更多迁移与开机自启配置细节请参阅 [MIGRATION_GUIDE.md](./MIGRATION_GUIDE.md)。
