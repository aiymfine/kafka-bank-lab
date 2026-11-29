#!/bin/bash
cd /mnt/c/Users/aiymka/kafka-bank-lab
for s in payment-service fraud-service card-service notification-service audit-service; do
  echo "===== $s ====="
  docker logs "$s" 2>&1 | tail -5
  # B9: services log plain text (kafkajs emits JSON lines) — count REAL error markers,
  # including the new "relay error" / "CONSUMER CRASH" lines from the v2 hardening
  docker logs "$s" 2>&1 | grep -icE 'error|fatal|crash' | sed 's/^/  error-lines: /'
done
echo "===== kafka topics ====="
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>&1
