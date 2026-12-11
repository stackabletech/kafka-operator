#!/usr/bin/env bash
# Usage: topic.sh <command> <topic> [argument]
#   create <topic> <key=value>      create a topic outside of KafkaTopics, with one config
#   set-config <topic> <key=value>  set a topic config the way an administrator would
#   listed|unlisted <topic>         the topic is, or is not, in Kafka
#   partitions <topic> <n>          the topic has exactly n partitions
#   has-config|lacks-config <topic> <key>[=<value>]
#                                   the topic has, or does not have, a topic-level config for the key,
#                                   or for the key with exactly that value
#
# Runs in a broker pod and talks to the brokers' TLS listener, so what it reports is Kafka's view,
# not the KafkaTopic's status.
set -euo pipefail

command=$1
topic=$2

# The tools would otherwise inherit the broker's heap and a log4j config that appends to the
# broker's own log file.
unset KAFKA_LOG4J_OPTS
export KAFKA_HEAP_OPTS=-Xmx128m

bootstrap="$(cat /stackable/listener-broker/default-address/address):$(cat /stackable/listener-broker/default-address/ports/kafka-tls)"
kafka() {
  local tool=$1
  shift
  "/stackable/kafka/bin/$tool" --bootstrap-server "$bootstrap" --command-config /stackable/config/client.properties "$@"
}
# A topic-level config is listed under "Dynamic configs" as an indented `key=value ...` line.
describe_configs() {
  kafka kafka-configs.sh --describe --entity-type topics --entity-name "$topic"
}
key_pattern() {
  if [[ $1 == *=* ]]; then
    echo "^\s+${1//./\\.}( |$)"
  else
    echo "^\s+${1//./\\.}="
  fi
}

case $command in
  create)
    kafka kafka-topics.sh --create --topic "$topic" --partitions 1 --replication-factor 1 --config "$3"
    ;;
  set-config)
    kafka kafka-configs.sh --alter --entity-type topics --entity-name "$topic" --add-config "$3"
    ;;
  listed)
    topics=$(kafka kafka-topics.sh --list)
    if ! grep --line-regexp --fixed-strings -- "$topic" <<<"$topics"; then
      echo "topic $topic is not in Kafka" >&2
      exit 1
    fi
    ;;
  unlisted)
    topics=$(kafka kafka-topics.sh --list)
    if grep --line-regexp --fixed-strings -- "$topic" <<<"$topics"; then
      echo "topic $topic is still in Kafka" >&2
      exit 1
    fi
    ;;
  partitions)
    description=$(kafka kafka-topics.sh --describe --topic "$topic")
    if ! grep --extended-regexp -- "PartitionCount:\s*$3\b" <<<"$description"; then
      echo "$description" >&2
      echo "topic $topic does not have $3 partitions" >&2
      exit 1
    fi
    ;;
  has-config)
    configs=$(describe_configs)
    if ! grep --extended-regexp -- "$(key_pattern "$3")" <<<"$configs"; then
      echo "$configs" >&2
      echo "topic $topic does not have $3 set" >&2
      exit 1
    fi
    ;;
  lacks-config)
    # Read before the test, because `set -e` does not apply inside an `if` condition, and a failing
    # describe must not read as "not set".
    configs=$(describe_configs)
    if grep --extended-regexp -- "$(key_pattern "$3")" <<<"$configs"; then
      echo "topic $topic still has $3 set" >&2
      exit 1
    fi
    ;;
  *)
    echo "unknown command: $command" >&2
    exit 2
    ;;
esac
