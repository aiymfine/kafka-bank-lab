#!/bin/bash
echo '--- outbound internet ---'
curl -s -m 6 -o /dev/null -w '%{http_code}\n' https://example.com || echo OUTBOUND_FAIL
echo '--- resolv.conf ---'
grep -v '^#' /etc/resolv.conf | grep -v '^$'
echo '--- routes ---'
ip route || echo NO_ROUTES
echo '--- interop (run windows exe from wsl) ---'
/mnt/c/Windows/System32/cmd.exe /c "echo INTEROP_OK" 2>&1 | tr -d '\r' | head -1
echo '--- windows host reachability from wsl ---'
timeout 3 bash -c 'echo > /dev/tcp/10.255.255.254/135' 2>/dev/null && echo "10.255.255.254:135 OPEN" || echo "10.255.255.254:135 closed"
timeout 3 bash -c 'echo > /dev/tcp/192.168.0.10/135' 2>/dev/null && echo "192.168.0.10:135 OPEN" || echo "192.168.0.10:135 closed"
