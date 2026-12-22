#!/bin/bash

docker compose -f tests/compose.yml up -d

sleep 15

cargo test --locked --all-targets
