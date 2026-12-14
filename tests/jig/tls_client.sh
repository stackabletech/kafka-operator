#!/usr/bin/env bash
# Usage: tls_client.sh <bootstrap> <check>
#   round-trip              with the client certificate, a record is written and read back
#   list                    lists the topics with the client certificate
#   list-without-cert       ... as a TLS client without a certificate
#   list-untrusted-cert     ... with a certificate from a CA named like the client-auth CA
#   list-by-ip              ... reaching a broker by IP address, which its certificate does not name
#   list-untrusted-server   ... trusting only a CA named like the brokers'
#
# Runs in tls-client.yaml, whose truststore holds the CA of the brokers' client listener.
# Each `list-` check is one the brokers or the client have to refuse, the step's `rejected:` names
# the refusal, and `list` is their control.
set -euo pipefail

bootstrap=$1
check=$2

tls=/stackable/client-tls
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
bin=/stackable/kafka/bin

config() {
  local keystore=$1
  cat <<CONFIG
security.protocol=SSL
ssl.truststore.location=$tls/truststore.p12
ssl.truststore.password=
default.api.timeout.ms=20000
request.timeout.ms=10000
CONFIG
  if [[ -n $keystore ]]; then
    printf 'ssl.keystore.location=%s\nssl.keystore.password=%s\n' "$keystore" "${2:-}"
  fi
}

first_host=${bootstrap%%,*}

case $check in
  round-trip)
    config "$tls/keystore.p12" > "$dir/client.properties"
    # shellcheck disable=SC2100 # a topic name, not arithmetic
    topic=tls-client
    record="tls-client-$RANDOM-$RANDOM"
    "$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$dir/client.properties" \
      --create --if-not-exists --topic "$topic"
    echo "$record" | "$bin/kafka-console-producer.sh" --bootstrap-server "$bootstrap" \
      --producer.config "$dir/client.properties" --topic "$topic" --sync
    # By partition rather than by group, so the read does not depend on __consumer_offsets being
    # created with enough brokers for its default replication factor of 3.
    read_back=$("$bin/kafka-console-consumer.sh" --bootstrap-server "$bootstrap" \
      --consumer.config "$dir/client.properties" --topic "$topic" --partition 0 --offset earliest \
      --max-messages 1000 --timeout-ms 20000 2>&1 || true)
    if ! grep --quiet --line-regexp --fixed-strings -- "$record" <<<"$read_back"; then
      echo "$read_back" | tail -20 >&2
      echo "record $record not read back" >&2
      exit 1
    fi
    ;;
  list)
    config "$tls/keystore.p12" > "$dir/client.properties"
    "$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$dir/client.properties" --list
    ;;
  list-without-cert)
    config "" > "$dir/client.properties"
    "$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$dir/client.properties" --list
    ;;
  list-untrusted-cert)
    # The client only sends a certificate whose issuer is named in the brokers' certificate request,
    # so a self-signed one is never sent and the brokers refuse a missing certificate instead. Every
    # SecretClass CA has the same name, so a CA with that name is also what a certificate from
    # another SecretClass looks like.
    ca_name=$(keytool -list -v -keystore "$tls/truststore.p12" -storepass "" 2>/dev/null | sed -n 's/^Owner: //p' | head -1)
    [[ -n $ca_name ]] || { echo "no CA in $tls/truststore.p12" >&2; exit 1; }
    keystore=$dir/untrusted.p12
    keytool_quiet() { keytool "$@" -keystore "$keystore" -storepass changeit 2>/dev/null; }
    keytool_quiet -genkeypair -alias ca -keyalg RSA -keysize 2048 -dname "$ca_name" -ext bc:c -validity 2 -storetype PKCS12 >/dev/null
    keytool_quiet -genkeypair -alias client -keyalg RSA -keysize 2048 -dname "CN=untrusted" -validity 2 >/dev/null
    keytool_quiet -certreq -alias client | keytool_quiet -gencert -alias ca -validity 2 -rfc > "$dir/chain.crt"
    keytool_quiet -exportcert -alias ca -rfc >> "$dir/chain.crt"
    keytool_quiet -importcert -alias client -file "$dir/chain.crt" -noprompt >/dev/null
    keytool_quiet -delete -alias ca
    config "$keystore" changeit > "$dir/client.properties"
    "$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$dir/client.properties" --list
    ;;
  list-by-ip)
    config "$tls/keystore.p12" > "$dir/client.properties"
    host=${first_host%:*}
    port=${first_host##*:}
    ip=$(getent ahostsv4 "$host" | awk 'NR == 1 { print $1 }')
    [[ -n $ip ]] || { echo "cannot resolve $host" >&2; exit 1; }
    "$bin/kafka-topics.sh" --bootstrap-server "$ip:$port" --command-config "$dir/client.properties" --list
    ;;
  list-untrusted-server)
    ca_name=$(keytool -list -v -keystore "$tls/truststore.p12" -storepass "" 2>/dev/null | sed -n 's/^Owner: //p' | head -1)
    [[ -n $ca_name ]] || { echo "no CA in $tls/truststore.p12" >&2; exit 1; }
    truststore=$dir/untrusted-ca.p12
    keytool -genkeypair -alias ca -keyalg RSA -keysize 2048 -dname "$ca_name" -ext bc:c -validity 2 \
      -storetype PKCS12 -keystore "$dir/ca.p12" -storepass changeit >/dev/null 2>&1
    keytool -exportcert -alias ca -rfc -keystore "$dir/ca.p12" -storepass changeit 2>/dev/null \
      | keytool -importcert -alias ca -noprompt -storetype PKCS12 -keystore "$truststore" -storepass changeit >/dev/null 2>&1
    config "" | sed "s#^ssl.truststore.location=.*#ssl.truststore.location=$truststore#; s#^ssl.truststore.password=.*#ssl.truststore.password=changeit#" > "$dir/client.properties"
    "$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$dir/client.properties" --list
    ;;
  *)
    echo "unknown check: $check" >&2
    exit 2
    ;;
esac
