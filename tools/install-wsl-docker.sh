#!/bin/bash
# Install Docker Engine (official repo) inside WSL Ubuntu-22.04
set -e
[ -d /run/systemd/system ] && echo SYSTEMD_ACTIVE || echo NO_SYSTEMD
echo "--- net check ---"
curl -sI -m 10 https://download.docker.com | head -1 || echo NET_FAIL
echo "--- install ---"
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq ca-certificates curl >/dev/null
install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
chmod a+r /etc/apt/keyrings/docker.asc
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo $VERSION_CODENAME) stable" > /etc/apt/sources.list.d/docker.list
apt-get update -qq
apt-get install -y -qq docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin >/dev/null
echo INSTALL_DONE
dockerd --version
docker --version
docker compose version
