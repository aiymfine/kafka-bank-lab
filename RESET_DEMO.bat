@echo off
REM ============================================================
REM  Kafka Bank lab 68733 - FULL DEMO RESET (run before a demo)
REM  down -v + up: removes containers AND anonymous volumes.
REM  NOTE: --force-recreate alone does NOT wipe state - the official
REM  postgres/kafka images declare VOLUME, so compose re-attaches the
REM  old anonymous volumes and previous state (blocked cards, stats)
REM  survives. Verified the hard way.
REM ============================================================
echo [1/2] Full reset: down -v + fresh up (12 containers)...
wsl -d Ubuntu-22.04 -u root -- bash /mnt/c/Users/aiymka/kafka-bank-lab/tools/reset-stack.sh

echo Waiting for services to become healthy (25s)...
timeout /t 25 /nobreak >nul

echo [2/2] Verifying clean state:
echo --- CARDS (want: all three ACTIVE) ---
curl.exe -s http://localhost:8003/api/cards
echo.
echo --- STATS (want: zero events) ---
curl.exe -s http://localhost:8005/api/stats
echo.
echo If cards are ACTIVE and stats are zero - you are demo-ready.
pause
