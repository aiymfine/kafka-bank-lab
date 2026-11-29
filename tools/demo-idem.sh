#!/bin/bash
# Scenario 5 (real): idempotency under redelivery.
# Stop consumer -> wait for group to empty -> reset offsets to earliest ->
# start -> fraud-service re-reads every event -> processed_events dedup swallows.
echo "=== checks before ==="
curl -s -m 5 "http://[::1]:8002/api/checks" | grep -o '"payment_id"' | wc -l | sed 's/^/checks: /'
echo "=== stop fraud-service, wait for group to empty (35s) ==="
docker stop fraud-service >/dev/null
sleep 35
echo "=== reset offsets to earliest ==="
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --group fraud-service \
  --topic payments.payment-created --reset-offsets --to-earliest --execute 2>&1 | tail -5
echo "=== start fraud-service ==="
docker start fraud-service >/dev/null
echo "=== waiting 30s for re-read ==="
sleep 30
echo "=== checks after (must be unchanged) ==="
curl -s -m 5 "http://[::1]:8002/api/checks" | grep -o '"payment_id"' | wc -l | sed 's/^/checks: /'
echo "=== skipped duplicates ==="
docker logs fraud-service 2>&1 | grep -c 'skip duplicate' | sed 's/^/skipped: /'
docker logs fraud-service 2>&1 | grep 'skip duplicate' | head -3
echo "=== notifications (must be unchanged) ==="
curl -s -m 5 "http://[::1]:8004/api/notifications" | grep -o '"title"' | wc -l | sed 's/^/notifications: /'
