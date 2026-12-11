#!/usr/bin/env bash
# Usage: records.sh write|read <bootstrap address> <record>
#
# `write` produces the record to the `records` topic, `read` requires it among what the topic holds.
# Both use the client config the operator renders for the client listener's protocol.
set -euo pipefail

mode=$1
bootstrap=$2
record=$3
topic=records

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
      --topic "$topic"
    ;;
  read)
    # By partition rather than by group: a consumer group needs __consumer_offsets, whose default
    # replication factor of 3 one broker cannot meet.
    read_back=$(bin/kafka-console-consumer.sh \
      --bootstrap-server "$bootstrap" \
      --consumer.config /stackable/config/client.properties \
      --topic "$topic" --partition 0 --offset earliest \
      --max-messages 100 --timeout-ms 10000 2>&1 || true)
    if grep -qx "$record" <<<"$read_back"; then
      echo "read back $record from $topic"
    else
      echo "expected $record in $topic, read back:"
      echo "$read_back"
      exit 1
    fi
    ;;
  *)
    echo "unknown mode $mode, expected write or read" >&2
    exit 2
    ;;
esac
