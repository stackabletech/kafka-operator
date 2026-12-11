#!/usr/bin/env bash
# Usage: quorum_voters.sh <count>
#
# Passes when the KRaft quorum has exactly <count> voters, the leader and its followers, as the
# controller this runs in describes it over the CONTROLLER listener with its own certificate. A
# controller whose pod is ready but which never joined the quorum is an observer, or absent.
set -euo pipefail

expected=$1

namespace=$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace)
controller=$HOSTNAME.test-kafka-controller-default-headless.$namespace.svc.cluster.local:9093

# The tool would otherwise inherit the controller's heap and its log4j config.
unset KAFKA_LOG4J_OPTS
export KAFKA_HEAP_OPTS=-Xmx128m

replication=$(/stackable/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-controller "$controller" \
  --command-config /tmp/admin-client.properties \
  describe --replication)
voters=$(tail -n +2 <<<"$replication" | awk '$NF == "Leader" || $NF == "Follower"' | wc -l)

if [[ $voters -ne $expected ]]; then
  echo "$replication"
  echo "$voters voters, expected $expected" >&2
  exit 1
fi
echo "$voters voters"
