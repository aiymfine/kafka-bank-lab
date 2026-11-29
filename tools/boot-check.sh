#!/bin/bash
# Boot-check after WSL restart: docker status + network mode
sleep 3
echo "docker: $(systemctl is-active docker)"
echo "daemon: $(docker info --format '{{.ServerVersion}}' 2>/dev/null || echo DOWN)"
echo "--- network ---"
ip -4 addr show | grep 'inet ' | grep -v '127.0.0.1/8'
