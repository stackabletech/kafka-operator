#!/usr/bin/env bash
# Usage: records.sh write|read <bootstrap address> <topic> <record>
#
# `write` produces the record to the topic, synchronously, so a failed send exits non-zero instead
# of only being logged. `read` requires it among what the topic holds. Both use the client config
# the operator renders for the client listener's protocol.
set -euo pipefail

mode=$1
bootstrap=$2
topic=$3
record=$4

cd /stackable/kafka
# The tools would otherwise inherit the broker's heap and its log4j config, which appends to the
# broker's own log file.
unset KAFKA_LOG4J_OPTS
export KAFKA_HEAP_OPTS=-Xmx128m

case $mode in
  write)
    echo "$record" | bin/kafka-console-producer.sh \
      --bootstrap-server "$bootstrap" \
      --producer.config /stackable/config/client.properties \
      --topic "$topic" \
      --sync
    ;;
  read)
    # By partition rather than by group, so a single broker, which cannot meet the default
    # replication factor of 3 of __consumer_offsets, can serve the read.
    read_back=$(bin/kafka-console-consumer.sh \
      --bootstrap-server "$bootstrap" \
      --consumer.config /stackable/config/client.properties \
      --topic "$topic" --partition 0 --offset earliest \
      --max-messages 100 --timeout-ms 10000 2>&1 || true)
    if grep -qx "$record" <<<"$read_back"; then
      echo "read back $record from $topic"
    else
      echo "$read_back" >&2
      echo "expected $record in $topic, not read back" >&2
      exit 1
    fi
    ;;
  *)
    echo "unknown mode $mode, expected write or read" >&2
    exit 2
    ;;
esac
