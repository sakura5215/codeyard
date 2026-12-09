#!/usr/bin/env bash
# Run every integration test against the local Kafka and MySQL from `make dev-up`.
# Packages run one after another: they share one test database and one message queue.
set -euo pipefail
cd "$(dirname "$0")/.."
export CODEYARD_TEST_KAFKA=127.0.0.1:9092
export CODEYARD_TEST_MYSQL_DSN='root:sakura@tcp(127.0.0.1:3307)/codeyard_test?parseTime=true&charset=utf8mb4&loc=Local'
go test -p 1 ./internal/queue/ ./internal/store/ ./internal/api/ ./internal/worker/ ./internal/billing/ ./internal/grpcapi/ -count=1 "$@"
