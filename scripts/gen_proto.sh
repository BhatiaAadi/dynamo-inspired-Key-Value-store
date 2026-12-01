#!/usr/bin/env bash
# Regenerate gRPC stubs from proto/kv.proto into kvstore/gen/.
set -euo pipefail
cd "$(dirname "$0")/.."
PY="${PYTHON:-.venv/bin/python}"
mkdir -p kvstore/gen
touch kvstore/gen/__init__.py
"$PY" -m grpc_tools.protoc -Iproto --python_out=kvstore/gen --grpc_python_out=kvstore/gen proto/kv.proto
# protoc emits an absolute import; make it package-relative.
sed -i.bak 's/^import kv_pb2 as kv__pb2/from . import kv_pb2 as kv__pb2/' kvstore/gen/kv_pb2_grpc.py
rm -f kvstore/gen/kv_pb2_grpc.py.bak
echo "generated kvstore/gen/kv_pb2.py and kv_pb2_grpc.py"
