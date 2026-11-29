#!/bin/bash
echo "=== docker ps (all) ==="
docker ps -a --format 'table {{.Names}}\t{{.Status}}' | head -15
echo "=== kafka logs (tail 30) ==="
docker logs kafka 2>&1 | tail -30
echo "=== kafka-topics from inside ==="
timeout 15 docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>&1 | head -5
echo "=== DNS test from payment-service ==="
docker exec payment-service getent hosts kafka 2>&1 || echo "getent failed"
echo "=== net test from payment-service ==="
docker exec payment-service node -e "const net=require('net');const s=net.connect(9092,'kafka',()=>{console.log('kafka:9092 CONNECTED');s.end()});s.on('error',e=>console.log('ERR',e.message));setTimeout(()=>process.exit(0),8000)" 2>&1
