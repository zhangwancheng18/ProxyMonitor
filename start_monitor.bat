@echo off
cd /d "%~dp0"
echo 正在启动代理流量监控服务...
start "" http://127.0.0.1:17897
node server.js
pause
