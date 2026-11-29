#!/bin/bash
echo "=== unix socket test ==="
timeout 8 docker info --format 'unix OK: {{.ServerVersion}}' 2>&1 || echo "UNIX HANG/FAIL"
echo "=== TCP test ==="
timeout 8 curl -s http://127.0.0.1:2375/_ping && echo " <- tcp OK" || echo "TCP HANG/FAIL"
echo "=== restart docker ==="
systemctl restart docker
sleep 4
timeout 8 docker info --format 'unix after restart: {{.ServerVersion}}' 2>&1 || echo "UNIX FAIL2"
timeout 8 curl -s http://127.0.0.1:2375/_ping && echo " <- tcp after restart OK" || echo "TCP FAIL2"
echo "=== journal since boot ==="
journalctl -u docker --no-pager --output=short -b | grep -iE 'error|fail|warn|listen' | tail -12
