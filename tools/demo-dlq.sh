#!/bin/bash
# Scenario 4: poison messages -> DLQ, system stays alive
# (poison publisher runs inside an existing service container — no extra build)
echo "=== sending poison messages via fraud-service container ==="
docker exec fraud-service node tools/publish-poison.js
echo "=== waiting 8s for consumers to route them ==="
sleep 8
echo "=== dead-letter topic contents ==="
timeout 12 docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic dead-letter --from-beginning \
  --max-messages 2 --timeout-ms 8000 2>/dev/null
echo ""
echo "=== fraud-service still healthy (no crash loop) ==="
docker logs fraud-service --since 2m 2>&1 | grep -icE 'error|fatal|crash' | sed 's/^/error-lines-last-2m: /'
curl -s -m 5 "http://[::1]:8002/health" && echo " <- fraud health OK"
echo "=== fraud log: DLQ routing lines ==="
docker logs fraud-service --since 2m 2>&1 | grep -i 'dlq\|skip duplicate' | tail -5
