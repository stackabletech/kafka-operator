#!/usr/bin/env bash
# Usage: round_trip.sh <bootstrap address>
#
# Produces one record and reads it back through the bootstrap Listener, with the client config the
# operator renders for the client listener's protocol.
set -euo pipefail

bootstrap=$1
topic=smoke
record="round-trip-$RANDOM"

cd /stackable/kafka
# The tools would otherwise inherit the broker's heap and its log4j config, which appends to the
# broker's own log file.
unset KAFKA_LOG4J_OPTS
export KAFKA_HEAP_OPTS=-Xmx128m

echo "$record" | bin/kafka-console-producer.sh \
  --bootstrap-server "$bootstrap" \
  --producer.config /stackable/config/client.properties \
  --topic "$topic"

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
  echo "wrote $record to $topic, read back:"
  echo "$read_back"
  exit 1
fi
