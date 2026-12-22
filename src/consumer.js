'use strict';
const http = require('node:http');
const {
  kafka,
  producerOptions,
  topic,
  dlq,
  db,
  log,
  fatal,
  groups,
  instance,
  shutdown,
} = require('./common');
const { apply } = require('./store');
const { handler } = require('./handler');
const service = process.argv[2];
if (!Object.hasOwn(groups, service)) throw Error('Choose analytics or fraud');
if (
  process.env.FRAUD_LIMIT &&
  (!Number.isSafeInteger(+process.env.FRAUD_LIMIT) || +process.env.FRAUD_LIMIT <= 0)
)
  throw Error('Invalid FRAUD_LIMIT');
const client = kafka(service);
const pool = db();
const producer = client.producer(producerOptions);
const consumer = client.consumer({
  groupId: groups[service],
  allowAutoTopicCreation: false,
  sessionTimeout: 30000,
  heartbeatInterval: 3000,
  maxWaitTimeInMs: 500,
});
let ready = false;
consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
  ready = true;
  log('joined', {
    service,
    group: groups[service],
    member: payload.memberId,
    assignment: payload.memberAssignment,
  });
});
consumer.on(consumer.events.CRASH, ({ payload }) => {
  ready = false;
  log('consumer_crash', { reason: payload.error.message, restart: payload.restart });
  if (!payload.restart) fatal(payload.error);
});
async function isolate(message, meta, reason) {
  const coords = [service, meta.topic, meta.partition, meta.offset];
  const exists = await pool.query(
    `SELECT 1 FROM quarantine WHERE service=$1 AND source_topic=$2
     AND partition_id=$3 AND kafka_offset=$4`,
    coords,
  );
  if (exists.rowCount) return;
  const id = coords.join(':');
  const value = JSON.stringify({
    id,
    source: meta,
    reason,
    key: message.key?.toString(),
    raw_base64: message.value?.toString('base64') ?? null,
  });
  const [record] = await producer.send({ topic: dlq, acks: -1, messages: [{ key: id, value }] });
  await pool.query(
    `INSERT INTO quarantine(service,source_topic,partition_id,kafka_offset,
     reason,dlq_partition,dlq_offset) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`,
    [...coords, reason, record.partition, record.baseOffset],
  );
}
async function start() {
  await pool.query('SELECT 1');
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  await consumer.run({
    autoCommit: false,
    partitionsConsumedConcurrently: 3,
    eachMessage: handler({
      service,
      worker: instance,
      log,
      isolate,
      apply: (evt, meta) => apply(pool, service, evt, meta),
      commit: (offsets) => consumer.commitOffsets(offsets),
    }),
  });
  const server = http
    .createServer(async (req, res) => {
      const ok =
        req.url === '/live' ||
        (ready &&
          (await pool.query('SELECT 1').then(
            () => true,
            () => false,
          )));
      res.writeHead(ok ? 200 : 503, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ service, instance, ok }));
    })
    .listen(Number(process.env.PORT || 3000));
  shutdown(async () => {
    ready = false;
    server.close();
    await consumer.disconnect();
    await producer.disconnect();
    await pool.end();
  });
}
start().catch(fatal);
