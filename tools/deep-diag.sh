#!/bin/bash
echo "=== listener owner ==="
ss -tlnp 'sport = :2375'
echo "=== v4 vs v6 ==="
timeout 5 curl -4 -s http://127.0.0.1:2375/_ping && echo " v4 OK" || echo "v4 FAIL"
timeout 5 curl -6 -s "http://[::1]:2375/_ping" && echo " v6 OK" || echo "v6 FAIL"
echo "=== bindv6only ==="
cat /proc/sys/net/ipv6/bindv6only
echo "=== fresh TCP listener sanity (port 23999) ==="
(timeout 15 socat TCP-LISTEN:23999,bind=127.0.0.1,fork SYSTEM:"echo HELLO_FROM_SOCAT" >/dev/null 2>&1 &)
sleep 1
timeout 5 bash -c 'exec 3<>/dev/tcp/127.0.0.1/23999; echo ping >&3; head -c 40 <&3' && echo " <- kernel TCP OK" || echo "kernel TCP FAIL"
echo "=== unix->tcp bridge on 23750 ==="
pkill -f 'TCP-LISTEN:23750' 2>/dev/null
(nohup socat TCP-LISTEN:23750,bind=127.0.0.1,fork UNIX-CONNECT:/run/docker.sock >/tmp/socat23750.log 2>&1 &)
sleep 1
timeout 6 curl -s http://127.0.0.1:23750/_ping && echo " <- BRIDGE OK" || echo "BRIDGE FAIL"
