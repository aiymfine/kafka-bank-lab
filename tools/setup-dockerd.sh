#!/bin/bash
# Configure dockerd to also listen on TCP 0.0.0.0:2375, enable+start via systemd
set -e
mkdir -p /etc/systemd/system/docker.service.d
cat > /etc/systemd/system/docker.service.d/tcp.conf <<'EOF'
[Service]
ExecStart=
ExecStart=/usr/bin/dockerd -H fd:// -H tcp://0.0.0.0:2375 --containerd=/run/containerd/containerd.sock
EOF
systemctl daemon-reload
systemctl enable --now docker
sleep 6
echo "service: $(systemctl is-active docker)"
echo "daemon: $(docker info --format '{{.ServerVersion}}')"
echo "wsl ip: $(hostname -I | awk '{print $1}')"
