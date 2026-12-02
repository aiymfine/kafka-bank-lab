@echo off
REM ============================================================
REM  Kafka Bank Payment Platform (lab 68733) - one-click start
REM  Starts: WSL Docker engine -> 12 containers -> localhost
REM  relay bridge (Windows->WSL) -> keepalive session
REM ============================================================
echo [1/4] Booting WSL + Docker engine (auto-start via systemd)...
wsl -d Ubuntu-22.04 -u root -- bash -c "for i in $(seq 1 45); do curl -s -m 2 http://127.0.0.1:23750/_ping >/dev/null 2>&1 && echo docker-ready && break; sleep 2; done"

echo [2/4] Starting the stack (12 containers)...
wsl -d Ubuntu-22.04 -u root -- bash -c "cd /mnt/c/Users/aiymka/kafka-bank-lab && docker compose up -d 2>&1 | tail -5"

echo [3a/4] Freeing lab ports from the WSL auto-forwarder (dllhost) if it grabbed them...
powershell -NoProfile -Command "$holders = netstat -ano -p tcp | Select-String 'LISTENING' | Select-String ':2375\s|:800[1-5]\s|:8090\s' | ForEach-Object { ($_.ToString() -split '\s+')[-1] } | Sort-Object -Unique; foreach ($p in $holders) { $proc = Get-CimInstance Win32_Process -Filter \"ProcessId=$p\"; if ($proc -and $proc.Name -ne 'node.exe') { Write-Host ('  freeing ' + $proc.Name + ' PID ' + $p); taskkill /PID $p /F | Out-Null } }"
timeout /t 2 /nobreak >nul

echo [3/4] Starting localhost relay bridge (ports 2375, 8001-8005, 8090)...
start "wsrelay" /min node C:\Users\aiymka\kafka-bank-lab\tools\wsrelay.js

echo [4/4] WSL keep-alive (prevents idle shutdown killing the stack)...
start "wsl-keepalive" /min wsl -d Ubuntu-22.04 -u root -- sleep infinity

echo Waiting for services to become healthy (25s)...
timeout /t 25 /nobreak >nul

echo.
echo ============================================================
echo  Stack is UP:
echo   Payment API    http://localhost:8001/api/payments
echo   Fraud rules    http://localhost:8002/api/rules
echo   Cards          http://localhost:8003/api/cards
echo   Notifications  http://localhost:8004/api/notifications
echo   Audit stats    http://localhost:8005/api/stats
echo   KAFKA UI       http://localhost:8090   (cluster: bank-68733)
echo.
echo  Demo scenarios:  powershell -File demo\run-demo.ps1 all
echo  Stop everything: wsl -d Ubuntu-22.04 -u root -- bash -c "cd /mnt/c/Users/aiymka/kafka-bank-lab && docker compose stop"
echo ============================================================
start http://localhost:8090
