#!/usr/bin/env sh
# Regenerate protobuf + gRPC stubs into eventlog/proto/
cd "$(dirname "$0")/.." && python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. --pyi_out=. eventlog/proto/eventlog.proto
