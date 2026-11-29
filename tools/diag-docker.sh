#!/bin/bash
echo "=== dockerd process ==="
ps aux | grep -E 'dockerd|containerd' | grep -v grep
echo "=== drop-in ==="
cat /etc/systemd/system/docker.service.d/tcp.conf 2>/dev/null || echo NO_DROPIN
echo "=== journal docker (last 25) ==="
journalctl -u docker --no-pager -n 25 --output=short 2>/dev/null | tail -25
echo "=== journal containerd (last 10) ==="
journalctl -u containerd --no-pager -n 10 --output=short 2>/dev/null | tail -10
