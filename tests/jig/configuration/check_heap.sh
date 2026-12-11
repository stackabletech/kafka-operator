#!/usr/bin/env bash
#   check_heap.sh <namespace> <pod>:<expected heap MiB>...
#
# Reads -Xmx off the running JVM's command line. kafka.yaml checks what the operator wrote, which
# passes just as well when the start script never turns it into -Xmx, or another -Xmx follows it.
set -euo pipefail

NAMESPACE="$1"

TARGETS=("${@:2}")
if [ ${#TARGETS[@]} -eq 0 ]; then
  echo "[FAIL] no targets given, expected pod:heap_mib pairs after the namespace" >&2
  exit 1
fi

for target in "${TARGETS[@]}"; do
  pod="${target%%:*}"
  expected="${target##*:}"

  # One argument per line, from `kafka.Kafka`, the main class of brokers and controllers alike.
  # shellcheck disable=SC2016 # expanded by the shell in the container
  if ! args=$(kubectl exec -n "$NAMESPACE" "$pod" -c kafka -- sh -c '
    for cmdline in /proc/[0-9]*/cmdline; do
      if tr "\0" "\n" < "$cmdline" | grep -qx kafka.Kafka; then
        tr "\0" "\n" < "$cmdline"
      fi
    done'); then
    echo "[FAIL] $pod: could not read its processes (kubectl exec failed)" >&2
    exit 1
  fi
  if [ -z "$args" ]; then
    echo "[FAIL] $pod: no process runs kafka.Kafka" >&2
    exit 1
  fi

  # The JVM takes the last -Xmx it is given, so an earlier one is no evidence.
  actual=$(grep -- '^-Xmx' <<< "$args" | tail -n 1 || true)
  if [ "$actual" != "-Xmx${expected}m" ]; then
    echo "[FAIL] $pod: the JVM runs with ${actual:-no -Xmx}, expected -Xmx${expected}m" >&2
    exit 1
  fi

  echo "[OK] $pod: the JVM runs with -Xmx${expected}m"
done
