#!/bin/bash
echo "=== docker events 13:25-13:35 ==="
docker events --since '2026-11-29T13:25:00' --until '2026-11-29T13:35:00' --filter type=container 2>/dev/null | grep -vE ' (create|attach|start): ' | head -40
echo "=== journal: docker unit 13:25-13:35 ==="
journalctl -u docker --since '2026-11-29 13:25' --until '2026-11-29 13:35' --no-pager -o short 2>/dev/null | grep -viE 'level=info' | tail -15
echo "=== kernel oom? ==="
journalctl -k --since '2026-11-29 13:25' --no-pager -o short 2>/dev/null | grep -iE 'oom|killed process|out of memory' | tail -8
dmesg 2>/dev/null | grep -iE 'oom|killed process' | tail -5
echo "=== wsl memory now ==="
free -h
