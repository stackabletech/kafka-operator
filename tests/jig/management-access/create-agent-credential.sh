#!/usr/bin/env bash
# Usage: create-agent-credential.sh <namespace>
#
# A client CA the brokers trust, and a certificate for the topic agent signed by it, as a user would
# provide them: the CA goes into the Secret the SecretClass reads, the agent's certificate into the
# Secret `managementAccess.authentication.userProvided.tls.secretName` names.
#
# openssl runs in the `test-helper` pod, since jig's image has none. The Secrets are written from
# here, so the pod needs no RBAC.
set -euo pipefail

namespace=$1
dir=$(mktemp -d)
trap 'rm -r "$dir"' EXIT

# shellcheck disable=SC2016 # expanded by the shell in the container
kubectl -n "$namespace" exec test-helper-0 -- timeout 30 sh -euc '
  cd "$(mktemp -d)"
  printf "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n" > extensions.cnf
  openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
    -subj "/CN=Test client CA" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -keyout ca.key -out ca.crt 2>/dev/null
  openssl req -newkey rsa:2048 -nodes \
    -subj "/CN=kafka-agent" \
    -keyout tls.key -out tls.csr 2>/dev/null
  openssl x509 -req -days 30 -in tls.csr \
    -CA ca.crt -CAkey ca.key -CAcreateserial \
    -extfile extensions.cnf \
    -out tls.crt 2>/dev/null
  tar -c ca.crt ca.key tls.crt tls.key' | tar -x -C "$dir"

kubectl create secret generic client-auth-ca --namespace "$namespace" \
  --from-file=ca.crt="$dir/ca.crt" --from-file=ca.key="$dir/ca.key"
kubectl create secret tls kafka-agent-credential --namespace "$namespace" \
  --cert="$dir/tls.crt" --key="$dir/tls.key"
