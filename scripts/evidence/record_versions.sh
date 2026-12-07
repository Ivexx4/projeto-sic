#!/usr/bin/env bash
set -euo pipefail

mkdir -p evidence
{
  echo "# Docker image digests"
  docker image ls --digests
  echo
  echo "# Docker Compose images"
  docker compose images
  echo
  echo "# Alarm-init packages/plugins from logs"
  docker compose logs alarms-init 2>/dev/null || true
} > evidence/versions.txt
