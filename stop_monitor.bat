@echo off
echo 正在停止代理流量监控服务...
powershell -NoLogo -NoProfile -Command "$pids = (Get-NetTCPConnection -LocalPort 17897 -State Listen -ErrorAction SilentlyContinue).OwningProcess | Select-Object -Unique; if ($pids) { foreach ($p in $pids) { Stop-Process -Id $p -Force; Write-Host ('已停止进程 PID: ' + $p) } } else { Write-Host '未检测到正在运行的监控服务。' }"
echo 完成！
timeout /t 2 >nul
