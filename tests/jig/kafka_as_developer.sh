#!/usr/bin/env bash
# Usage: kafka_as_developer.sh <bootstrap> <check> <topic>
#   ensure-exists <topic>    creating the topic succeeds, or it exists already
#   create <topic>           creates the topic
#   delete <topic>           deletes the topic
#   describe <topic>         describes the topic
#   round-trip <topic>       a record produced is read back through a consumer group
#   denied-produce <topic>   the authorizer refuses a record for the topic
#   describe-plain <topic>   describes the topic, authenticating with SASL PLAIN
#
# Runs as `developer/access-kafka.<namespace>.svc.cluster.local@$KERBEROS_REALM` from
# kerberos-client.yaml. The OPA cases' policies grant it CREATE, DESCRIBE, READ and WRITE on
# `test-topic`, DESCRIBE and READ on every consumer group, and IDEMPOTENT_WRITE on the cluster, and
# nothing else.
#
# Callers expect `create`, `delete` and `describe-plain` to be refused, and their `rejected:` says
# by what.
# `denied-produce` passes only on the authorizer refusing the topic, not on a missing ticket or a
# refused IDEMPOTENT_WRITE.
set -euo pipefail

bootstrap=$1
check=$2
topic=$3

namespace=$(cat /var/run/secrets/kubernetes.io/serviceaccount/namespace)
config=/tmp/developer.properties
cat > "$config" <<CONFIG
security.protocol=SASL_SSL
sasl.mechanism=GSSAPI
sasl.kerberos.service.name=kafka
ssl.truststore.type=PEM
ssl.truststore.location=/stackable/tls-ca/ca.crt
sasl.jaas.config=com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true storeKey=true keyTab="/stackable/kerberos/keytab" principal="developer/access-kafka.$namespace.svc.cluster.local@$KERBEROS_REALM";
CONFIG

bin=/stackable/kafka/bin

case $check in
  ensure-exists)
    "$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$config" \
      --create --if-not-exists --topic "$topic"
    ;;
  create)
    "$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$config" \
      --create --topic "$topic"
    ;;
  delete)
    "$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$config" \
      --delete --topic "$topic"
    ;;
  describe)
    "$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$config" \
      --describe --topic "$topic"
    ;;
  round-trip)
    record="developer-$RANDOM-$RANDOM"
    echo "$record" | "$bin/kafka-console-producer.sh" --bootstrap-server "$bootstrap" \
      --producer.config "$config" --topic "$topic" --sync
    # A new group per call, so the record is found from the beginning whatever ran before.
    received=$("$bin/kafka-console-consumer.sh" --bootstrap-server "$bootstrap" \
      --consumer.config "$config" --group "developer-$RANDOM" --topic "$topic" \
      --from-beginning --max-messages 1000 --timeout-ms 30000 2>&1 || true)
    if ! grep --quiet --line-regexp --fixed-strings -- "$record" <<<"$received"; then
      echo "record $record not read back; got:" >&2
      echo "$received" | tail -20 >&2
      exit 1
    fi
    ;;
  denied-produce)
    # The console producer logs a failed send and can still exit 0, so the error decides here.
    out=$(echo refused | "$bin/kafka-console-producer.sh" --bootstrap-server "$bootstrap" \
      --producer.config "$config" --topic "$topic" --producer-property max.block.ms=20000 2>&1 || true)
    if ! grep --quiet --fixed-strings "Topic authorization failed for topics [$topic]" <<<"$out"; then
      echo "$out" | tail -10
      echo "no topic authorization error for a record to $topic" >&2
      exit 1
    fi
    ;;
  describe-plain)
    plain=/tmp/plain.properties
    cat > "$plain" <<CONFIG
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
ssl.truststore.type=PEM
ssl.truststore.location=/stackable/tls-ca/ca.crt
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="developer" password="developer";
default.api.timeout.ms=20000
request.timeout.ms=10000
CONFIG
    "$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$plain" \
      --describe --topic "$topic"
    ;;
  *)
    echo "unknown check: $check" >&2
    exit 2
    ;;
esac
