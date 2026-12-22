#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")/.."
: "${KAFKA_HOME:?Set absolute KAFKA_HOME to Kafka 3.9.1}"
export NODE_ID="$1" DATA_ROOT="$PWD/.lab/kafka-$1"
export VOTERS="0@127.0.0.1:19093,1@127.0.0.1:19193,2@127.0.0.1:19293"
export BROKER_PORT=$((19092 + 100 * NODE_ID)) CTRL_PORT=$((19093 + 100 * NODE_ID))
export ADVERTISED="127.0.0.1:$BROKER_PORT"
exec sh k8s/broker.sh
