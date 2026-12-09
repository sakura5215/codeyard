BINARY_DIR := bin
PKGS := ./cmd/gateway ./cmd/worker ./cmd/billing

.PHONY: build test test-integration test-docker test-linux lint tidy dev-up dev-down e2e

# 本地依赖：make dev-up（Kafka 127.0.0.1:9092，MySQL 127.0.0.1:3307）
KAFKA ?= 127.0.0.1:9092
MYSQL_DSN ?= root:sakura@tcp(127.0.0.1:3307)/codeyard_test?parseTime=true&charset=utf8mb4&loc=Local
SANDBOX_IMAGE ?= codeyard-sandbox

build:
	go build -o $(BINARY_DIR)/gateway ./cmd/gateway
	go build -o $(BINARY_DIR)/worker ./cmd/worker
	go build -o $(BINARY_DIR)/billing ./cmd/billing
	go build -o $(BINARY_DIR)/fakellm ./cmd/fakellm
	go build -o $(BINARY_DIR)/flowdump ./cmd/flowdump

test:
	go test ./...

# 连接真实的 Kafka 和 MySQL 跑集成测试（需要先 make dev-up）。
# 各个包共用同一个测试数据库和消息队列，所以按包顺序执行（-p 1），不能并行。
test-integration:
	CODEYARD_TEST_KAFKA=$(KAFKA) CODEYARD_TEST_MYSQL_DSN='$(MYSQL_DSN)' go test -p 1 ./internal/queue/ ./internal/store/ ./internal/api/ ./internal/worker/ ./internal/billing/ -count=1

# Docker 沙箱实测：连接真实的 Docker，在任务镜像里执行命令（需要先构建镜像：
# docker build -t codeyard-sandbox deploy/sandbox）。
test-docker:
	CODEYARD_TEST_DOCKER_IMAGE=$(SANDBOX_IMAGE) go test ./internal/harness/sandbox/ -run Docker -count=1 -v

# 在 Linux 上跑单元测试：把测试程序编译成 Linux 版本，放进任务镜像里执行。
test-linux:
	bash scripts/test-linux.sh

# 端到端演示：启动假模型和三个进程，提交一个任务，打印消息流。SANDBOX=docker 时在容器里执行命令。
e2e:
	bash scripts/e2e.sh

dev-up:
	docker compose -f deploy/docker-compose.dev.yml up -d

dev-down:
	docker compose -f deploy/docker-compose.dev.yml down

lint:
	go vet ./...

tidy:
	go mod tidy
