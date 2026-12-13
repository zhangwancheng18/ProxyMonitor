# 多代理与总流量实时监控程序（ProxyMonitor v3）迁移与安装指南

本程序基于 Node.js 内置模块与 `node:sqlite` 构建，**零第三方 npm 依赖、免管理员权限、纯本地离线运行**，支持自动识别多种代理客户端，拷贝到其他 Windows 电脑即可**零配置直接运行**。

---

## 一、 支持的代理客户端

1. **Clash / Mihomo 系（全自动识别目录与密钥）**：
   * Clash Verge / Clash Verge Rev / Mihomo Party / Clash Nyanpasu / FlClash
   * 自动探测 `%APPDATA%` 下的配置目录、命名管道（Named Pipe）、HTTP 控制器与 `secret`，支持精确到进程/域名统计、一键断开连接、夜间自动熔断及自定义规则热重载。
2. **v2rayN（sing-box / Xray 双内核智能去重）**：
   * **sing-box / TUN 模式**：自动对接 `http://127.0.0.1:10814`（Clash API），精确监控每个进程与域名、支持一键断开连接与夜间自动熔断。
   * **纯 Xray 系统代理模式**：自动对接 `http://127.0.0.1:10812/debug/vars`（Xray Metrics），精确统计代理/直连流量与速率，并展示当前连入 Xray 端口的客户端进程。
   * **TUN + Xray 串联模式**：自动去重，避免同一份流量被 sing-box 和 Xray 重复统计。
3. **其他支持 Clash API 的客户端**（如 Nekoray、Hiddify 等）：
   * 可直接在网页右上角 **「设置」→「其他自定义 Clash API 代理」** 中一键添加接口地址与密钥。

---

## 二、 环境要求

1. **操作系统**：Windows 10 / Windows 11
2. **Node.js**：版本 **≥ 22.5**（推荐安装 **Node.js 24 LTS**，因程序使用内置 `node:sqlite`）
   * 在终端输入 `node -v` 可检查版本。
   * 国内镜像下载：`https://npmmirror.com/mirrors/node/`

---

## 三、 迁移到新电脑（只需 3 步，零代码修改）

1. **复制文件夹**：将整个 `ProxyMonitor` 文件夹复制到新电脑的任意位置（例如 `D:\ProxyMonitor`）。
2. **清理旧数据**：**删除**新电脑 `ProxyMonitor` 目录下的 `data` 文件夹（避免混入旧电脑的历史统计，新电脑启动时会自动新建空白数据库）。
3. **直接启动**：
   * 确保新电脑的 Clash Verge 或 v2rayN 已运行；
   * 双击 `start_monitor.bat`，浏览器会自动打开 http://127.0.0.1:17897 ；
   * 顶部自动亮起对应代理的绿色在线状态标签即表示迁移成功。

> **说明**：新电脑无需修改 `server.js` 中的用户名或路径，程序会自动通过 `%APPDATA%` 识别当前用户的 Clash 配置目录与密钥。仅当新电脑修改了 v2rayN 默认的 API 端口（非 `10814` / `10812`）时，在网页右上角 **「设置」** 中修改即可。

---

## 四、 开机后台静默自启动（可选）

1. 按 `Win + R` 打开“运行”，输入 `shell:startup` 回车，打开 Windows 启动文件夹。
2. 右键 `ProxyMonitor\start_silent.vbs` → **创建快捷方式**，将快捷方式拖进启动文件夹即可。
3. 开机后程序将在纯后台静默运行（任务栏不显示终端窗口），随时访问 http://127.0.0.1:17897 查看面板。

* **临时停止后台服务**：双击 `stop_monitor.bat`。
* **取消开机自启**：删除启动文件夹中的快捷方式，或在 **任务管理器 → 启动应用** 中禁用。

---

## 五、 常见问题排查

1. **所有代理标签均显示灰色离线**
   * 确认 Clash Verge 或 v2rayN 已打开并启动了代理内核；
   * 若使用 v2rayN 且修改过本地监听端口，请在网页右上角 **「设置」** 中核对 `sing-box Clash API` 与 `Xray Metrics` 端口（可在 v2rayN 的 `binConfigs\configPre.json` 与 `config.json` 中查看实际端口）。
2. **双击 `start_monitor.bat` 闪退或提示 `Cannot find module 'node:sqlite'`**
   * 说明 Node.js 版本低于 `22.5`，请升级至 **Node.js 24 LTS**。
3. **端口 `17897` 被占用**
   * 在 `config.json` 中将 `"port"` 改为其他端口（如 `17898`），并同步修改 `start_monitor.bat` 和 `stop_monitor.bat` 中的端口号即可。
