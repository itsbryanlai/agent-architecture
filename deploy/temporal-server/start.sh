#!/bin/sh
# Starts the server, and once it answers makes sure the namespace is there. Both are safe to repeat.
set -eu

namespace="${TEMPORAL_NAMESPACE:-default}"
retention="${TEMPORAL_RETENTION:-7d}"

ensure_namespace() {
  until temporal operator cluster health >/dev/null 2>&1; do sleep 1; done
  until temporal operator namespace describe --namespace "$namespace" >/dev/null 2>&1; do
    temporal operator namespace create --namespace "$namespace" --retention "$retention" >/dev/null 2>&1 || true
    sleep 1
  done
  temporal operator namespace update --namespace "$namespace" --retention "$retention" >/dev/null
}
export TEMPORAL_ADDRESS="127.0.0.1:${FRONTEND_GRPC_PORT:-7233}"
ensure_namespace &

exec /etc/temporal/entrypoint.sh
