#!/bin/sh
set -eu
id=${NODE_ID:-${HOSTNAME##*-}}
bin=${KAFKA_HOME:-/opt/kafka}/bin
data=${DATA_ROOT:-/var/lib/kafka/data}
mkdir -p "$data"
export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xms256m -Xmx512m}"
export LOG_DIR="$data/logs"
export KAFKA_JVM_PERFORMANCE_OPTS="-XX:ActiveProcessorCount=2 -XX:+UseG1GC"
cfg="$data/server.properties"
cat > "$cfg" <<PROPS
process.roles=broker,controller
node.id=$id
controller.quorum.voters=${VOTERS:-0@kafka-0.kafka:9093,1@kafka-1.kafka:9093,2@kafka-2.kafka:9093}
listeners=PLAINTEXT://:${BROKER_PORT:-9092},CONTROLLER://:${CTRL_PORT:-9093}
advertised.listeners=PLAINTEXT://${ADVERTISED:-kafka-$id.kafka:9092}
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
log.dirs=$data/records
auto.create.topics.enable=false
num.partitions=3
default.replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false
offsets.topic.num.partitions=6
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
log.retention.hours=168
group.initial.rebalance.delay.ms=1000
PROPS
if [ ! -f "$data/records/meta.properties" ]; then
  "$bin/kafka-storage.sh" format -t "${CLUSTER_ID:-MkU3OEVBNTcwNTJENDM2Qk}" -c "$cfg"
fi
exec "$bin/kafka-server-start.sh" "$cfg"
