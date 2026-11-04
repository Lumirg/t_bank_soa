#!/usr/bin/env sh
set -eu

ROOT="$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)"
OUT="${ROOT}/generated"

rm -rf "${OUT}"
mkdir -p "${OUT}"

docker run --rm \
  --user "$(id -u):$(id -g)" \
  -v "${ROOT}/proto:/proto:ro" \
  -v "${OUT}:/out" \
  python:3.12-slim \
  sh -c "pip install --no-cache-dir grpcio-tools==1.70.0 protobuf==5.29.3 >/tmp/pip.log \
    && python -m grpc_tools.protoc -I/proto --python_out=/out --grpc_python_out=/out /proto/flight/v1/flight.proto \
    && touch /out/flight/__init__.py /out/flight/v1/__init__.py"

echo "generated -> ${OUT}"
