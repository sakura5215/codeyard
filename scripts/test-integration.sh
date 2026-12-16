#!/usr/bin/env bash
# Run every integration test against the local Kafka, MySQL and Redis from `make dev-up`.
# Packages run one after another: they share one test database and one message queue.
set -euo pipefail
cd "$(dirname "$0")/.."
export CODEYARD_TEST_KAFKA=127.0.0.1:9092
export CODEYARD_TEST_MYSQL_DSN='root:sakura@tcp(127.0.0.1:3307)/codeyard_test?parseTime=true&charset=utf8mb4&loc=Local'
# 缓存层的集成测试连容器里的 Redis（7.x）；REDIS_ADDR 留空时它自动跳过。
export CODEYARD_TEST_REDIS_ADDR=127.0.0.1:6379
go test -p 1 ./internal/cache/ ./internal/queue/ ./internal/store/ ./internal/api/ ./internal/worker/ ./internal/billing/ ./internal/grpcapi/ -count=1 "$@"
