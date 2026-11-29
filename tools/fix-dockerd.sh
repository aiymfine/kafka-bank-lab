#!/bin/bash
# Fix dockerd hang: explicit --tls=false removes the intentional startup slowdown;
# clean restart now that containerd is fully up.
set -e
cat > /etc/systemd/system/docker.service.d/tcp.conf <<'EOF'
[Service]
ExecStart=
ExecStart=/usr/bin/dockerd -H fd:// -H tcp://0.0.0.0:2375 --tls=false --containerd=/run/containerd/containerd.sock
EOF
systemctl daemon-reload
systemctl restart docker
# wait for readiness up to 60s
for i in $(seq 1 30); do
  if curl -s -m 2 http://127.0.0.1:2375/_ping >/dev/null 2>&1; then
    echo "READY after ${i}x2s"
    break
  fi
  sleep 2
done
echo "docker: $(systemctl is-active docker)"
ss -tln | grep 2375 || echo NO_LISTENER
curl -s -m 5 http://127.0.0.1:2375/_ping && echo " <- ping OK"
journalctl -u docker --no-pager -n 8 --output=short | tail -8
