#!/bin/bash
set -euo pipefail
trap 'docker compose -f tests/compose.yml down -v' EXIT

docker compose -f tests/compose.yml up -d --wait --wait-timeout 90

cargo test --locked --all-targets

echo "All good"
