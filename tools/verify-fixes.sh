#!/bin/bash
# verify-fixes.sh — post-hardening checks: v2 markers, common libs, health, log tail
cd /mnt/c/Users/aiymka/kafka-bank-lab

echo "=== v2 code markers (expect >0 in every service) ==="
for s in payment-service fraud-service card-service notification-service audit-service; do
  m=$(docker exec "$s" grep -c post-review "/app/services/$s/index.js" 2>&1)
  echo "$s: $m"
done

echo "=== common libs inside payment-service image ==="
docker exec payment-service ls /app/common/

echo "=== health endpoints ==="
for p in 8001 8002 8003 8004 8005; do
  echo -n "port $p -> "
  curl -s -m 5 "http://[::1]:$p/health" || echo -n "unreachable"
  echo ""
done

echo "=== payment-service log tail ==="
docker logs payment-service 2>&1 | tail -6

echo "=== error scan across services (expect 0-1 lines) ==="
for s in payment-service fraud-service card-service notification-service audit-service; do
  n=$(docker logs "$s" 2>&1 | grep -icE "error|fatal|crash")
  echo "$s: $n"
done
