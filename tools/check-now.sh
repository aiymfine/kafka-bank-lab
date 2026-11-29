#!/bin/bash
echo "docker: $(systemctl is-active docker)"
echo "--- 2375 listener ---"
ss -tln | grep 2375 || echo NO_LISTENER
echo "--- ping ---"
curl -s -m 5 http://127.0.0.1:2375/_ping && echo " <- OK"
echo "--- interfaces (full) ---"
ip -br addr
