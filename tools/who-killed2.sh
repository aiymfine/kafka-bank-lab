#!/bin/bash
echo "=== dockerd process age ==="
ps -o pid,etime,lstart,cmd -C dockerd | head -3
echo "=== docker unit timestamps ==="
systemctl show docker -p ActiveEnterTimestamp -p ExecMainStartTimestamp
echo "=== journal docker 18:20-18:35 local ==="
journalctl -u docker --since '2026-11-29 18:20' --until '2026-11-29 18:35' --no-pager -o short | grep -vE 'level=info' | tail -25
echo "=== docker events (correct window) ==="
docker events --since '2026-11-29T13:20:00Z' --until '2026-11-29T13:35:00Z' --filter type=container 2>&1 | grep -E 'kill|die|stop' | head -20
echo "=== live-restore ==="
docker info 2>/dev/null | grep -iA1 'live restore'
