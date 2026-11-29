#!/bin/bash
# Install the docker API bridge as a systemd service (127.0.0.1:23750 -> unix socket)
# Reason: dockerd's dual-stack [::]:2375 listener hangs on IPv4 connections in this
# WSL kernel; the unix socket works fine. socat bridges TCP -> unix reliably.
set -e
cat > /etc/systemd/system/docker-api-bridge.service <<'EOF'
[Unit]
Description=Docker API TCP bridge (127.0.0.1:23750 -> /run/docker.sock)
After=docker.service
Requires=docker.service

[Service]
ExecStart=/usr/bin/socat TCP-LISTEN:23750,bind=127.0.0.1,fork UNIX-CONNECT:/run/docker.sock
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
EOF
pkill -f 'TCP-LISTEN:23750' 2>/dev/null || true
systemctl daemon-reload
systemctl enable --now docker-api-bridge
sleep 1
echo "bridge: $(systemctl is-active docker-api-bridge)"
timeout 5 curl -s http://127.0.0.1:23750/_ping && echo " <- bridge OK"
