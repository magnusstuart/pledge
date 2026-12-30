#!/bin/bash
set -euo pipefail

trap 'kill "$(cat pledge.pid)" 2>/dev/null || true; docker compose -f tests/compose.yml down -v' EXIT

# Start the two postgres containers
docker compose -f tests/compose.yml up -d --wait --wait-timeout 90

# Start pledge
pushd tests >/dev/null
nohup ../target/debug/pledge >../pledge.log 2>&1 </dev/null &
echo $! >../pledge.pid
popd >/dev/null

cargo test --locked --all-targets

echo "All good"
