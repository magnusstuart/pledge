#!/bin/bash

docker compose -f tests/compose.yml up -d

sleep 15s

cargo test --locked --all-targets
