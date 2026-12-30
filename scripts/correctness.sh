#!/bin/bash
set -euo pipefail
trap 'kill "$(cat pledge.pid)" 2>/dev/null || true; rm -f pledge.pid; docker compose -f tests/compose.yml down -v' EXIT

# Go to repo root
repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

# Start the two postgres containers
docker compose -f tests/compose.yml up -d --wait --wait-timeout 90

# Start pledge
cargo build --locked
CONFIG_PATH=tests/pledge.toml nohup ./target/debug/pledge >pledge.log 2>&1 </dev/null &
echo $! >pledge.pid

cargo test --locked --all-targets

echo "All good"
