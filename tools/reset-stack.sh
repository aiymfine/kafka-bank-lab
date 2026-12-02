#!/bin/bash
set -e
# Fix: broken Docker Desktop leftovers in /usr/local/lib/docker/cli-plugins shadow the
# WORKING plugins in /usr/libexec/docker/cli-plugins for the root user (the default user
# aiymfine was already fixed via ~/.docker/cli-plugins copies on 30 Nov).
if [ -d /usr/local/lib/docker/cli-plugins ] && [ ! -d /usr/local/lib/docker/cli-plugins.desktop-dead ]; then
  mv /usr/local/lib/docker/cli-plugins /usr/local/lib/docker/cli-plugins.desktop-dead
  echo "MOVED broken Desktop cli-plugins aside (cli-plugins.desktop-dead)"
fi
echo "--- compose check (root) ---"
docker compose version
# Full reset: down -v removes containers AND anonymous volumes (postgres/kafka data lives
# in anon volumes because the official images declare VOLUME — a plain force-recreate
# PRESERVES them, which is why the first reset attempt kept blocked cards).
echo "--- full reset: down -v ---"
cd /mnt/c/Users/aiymka/kafka-bank-lab
docker compose down -v 2>&1 | tail -3
echo "--- fresh up ---"
docker compose up -d 2>&1 | tail -4
echo "=== RESET_DONE ==="
