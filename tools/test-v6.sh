#!/bin/bash
echo "=== socat to v6 target 8001 ==="
printf 'GET /health HTTP/1.0\r\nHost: x\r\n\r\n' | timeout 6 socat - "TCP:[::1]:8001" | head -2
echo "=== v6 listeners for all demo ports ==="
ss -tln | grep -E ':(8001|8002|8003|8004|8005|8090)\b' | grep '::'
