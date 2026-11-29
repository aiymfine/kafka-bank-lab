#!/bin/bash
# Verify dockerd TCP listener state after full startup
echo "docker: $(systemctl is-active docker)"
echo "--- listening sockets ---"
ss -tln | grep -E '2375|LISTEN' | head -8
echo "--- dockerd reachable inside WSL ---"
curl -s -m 5 http://127.0.0.1:2375/_ping && echo " <- ping OK"
