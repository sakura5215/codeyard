#!/usr/bin/env bash
# Regenerate the gRPC code from the definitions under proto/.
#
# Requires protoc, protoc-gen-go and protoc-gen-go-grpc on PATH, for example:
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
#   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
#
# Generated code goes to gen/codeyard/v1 and is committed: builds do not need protoc.
set -euo pipefail
cd "$(dirname "$0")/.."
protoc -I proto \
  --go_out=gen --go_opt=module=github.com/sakura5215/codeyard/gen \
  --go-grpc_out=gen --go-grpc_opt=module=github.com/sakura5215/codeyard/gen \
  codeyard/v1/admin.proto codeyard/v1/common.proto codeyard/v1/events.proto codeyard/v1/codeyard.proto
echo "generated code is up to date: gen/codeyard/v1"
