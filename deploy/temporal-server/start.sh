#!/bin/sh
# Starts the server, and once it answers makes sure the namespace is there. Both are safe to repeat.
set -eu

namespace="${TEMPORAL_NAMESPACE:-default}"
retention="${TEMPORAL_RETENTION:-7d}"

ensure_namespace() {
  # How long a start may take is the health check's to judge; the 2 minutes begin once it answers.
  until temporal operator cluster health >/dev/null 2>&1; do sleep 1; done
  for _ in $(seq 120); do
    if temporal operator namespace describe --namespace "$namespace" >/dev/null 2>&1 ||
      error=$(temporal operator namespace create --namespace "$namespace" --retention "$retention" 2>&1); then
      if error=$(temporal operator namespace update --namespace "$namespace" --retention "$retention" 2>&1); then
        return
      fi
    fi
    sleep 1
  done
  # A server without its namespace is of no use, but its health check passes: end it, so it shows.
  echo "the namespace is not there after 2 minutes, stopping the server: $error" >&2
  kill "$$"
}
export TEMPORAL_ADDRESS="127.0.0.1:${FRONTEND_GRPC_PORT:-7233}"
ensure_namespace &

exec /etc/temporal/entrypoint.sh
