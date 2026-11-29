#!/bin/bash
set -e
echo "--- listeners before restart ---"
ss -tlnp | grep 2375 || echo "no 2375 listener"
systemctl restart docker
sleep 6
echo "--- listeners after restart ---"
ss -tlnp | grep 2375 || echo "STILL no 2375 listener"
echo "--- local curl via TCP ---"
curl -s -m 5 http://localhost:2375/version | head -c 200 || echo CURL_FAIL
echo
echo "--- service status ---"
systemctl is-active docker
