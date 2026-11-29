#!/bin/bash
# verify-idem.sh — idempotency under redelivery (B1): reset fraud-service group offsets
# to earliest, restart, and prove every event is skipped as a duplicate with NO state change.
# v2: waits for the group to actually go Empty (kafka session timeout = 30s) before
# resetting offsets — a Stable group rejects the reset and the test would be a false pass.
cd /mnt/c/Users/aiymka/kafka-bank-lab
KCG=/opt/kafka/bin/kafka-consumer-groups.sh

BEFORE_CHECKS=$(docker exec pg-fraud psql -U fraud -d frauddb -t -A -c "SELECT count(*) FROM fraud_checks")
BEFORE_OUTBOX=$(docker exec pg-fraud psql -U fraud -d frauddb -t -A -c "SELECT count(*) FROM outbox_events")
echo "BEFORE: fraud_checks=$BEFORE_CHECKS outbox=$BEFORE_OUTBOX"

echo "=== stop fraud-service ==="
docker compose stop fraud-service >/dev/null 2>&1

echo "=== wait until the group is Empty (session timeout 30s) ==="
for i in $(seq 1 16); do
  if docker exec kafka $KCG --bootstrap-server localhost:9092 --describe --group fraud-service 2>&1 | grep -qiE "no active members|Empty"; then
    echo "group empty after ~$((i*5-5))s of waiting"
    break
  fi
  sleep 5
done

echo "=== reset offsets to earliest ==="
docker exec kafka $KCG --bootstrap-server localhost:9092 --group fraud-service \
  --reset-offsets --to-earliest --topic payments.payment-created --execute 2>&1 | tail -5

echo "=== start fraud-service ==="
docker compose start fraud-service >/dev/null 2>&1
sleep 20

SKIPS=$(docker logs fraud-service --since 4m 2>&1 | grep -c "skip duplicate")
AFTER_CHECKS=$(docker exec pg-fraud psql -U fraud -d frauddb -t -A -c "SELECT count(*) FROM fraud_checks")
AFTER_OUTBOX=$(docker exec pg-fraud psql -U fraud -d frauddb -t -A -c "SELECT count(*) FROM outbox_events")
echo "AFTER:  fraud_checks=$AFTER_CHECKS outbox=$AFTER_OUTBOX"
echo "skip-duplicate lines during replay: $SKIPS"

if [ "$SKIPS" -gt 0 ] && [ "$BEFORE_CHECKS" = "$AFTER_CHECKS" ] && [ "$BEFORE_OUTBOX" = "$AFTER_OUTBOX" ]; then
  echo "IDEMPOTENCY: PASS ($SKIPS events replayed, all skipped, state unchanged)"
else
  echo "IDEMPOTENCY: FAIL (skips=$SKIPS checks=$BEFORE_CHECKS->$AFTER_CHECKS outbox=$BEFORE_OUTBOX->$AFTER_OUTBOX)"
fi
