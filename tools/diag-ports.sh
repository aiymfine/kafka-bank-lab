#!/bin/bash
echo "=== v4 published port ==="
timeout 5 curl -s http://127.0.0.1:8001/health && echo " <- v4 OK" || echo "v4 FAIL"
echo "=== v6 published port ==="
timeout 5 curl -s "http://[::1]:8001/health" && echo " <- v6 OK" || echo "v6 FAIL"
echo "=== listeners on 8001 ==="
ss -tlnp 'sport = :8001'
echo "=== all docker-proxy processes ==="
ps aux | grep -i docker-proxy | grep -v grep | head -5 || echo "no docker-proxy"
echo "=== container IP ==="
IP=$(docker inspect payment-service --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
echo "payment-service IP: $IP"
echo "=== direct container access ==="
timeout 5 curl -s "http://$IP:3000/health" && echo " <- container direct OK" || echo "container direct FAIL"
echo "=== nft docker rules ==="
nft list table ip docker-bridges 2>&1 | head -25
