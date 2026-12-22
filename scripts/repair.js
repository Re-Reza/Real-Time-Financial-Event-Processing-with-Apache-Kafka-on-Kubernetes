'use strict';
const { kafka, dlq, db, fatal, sleep } = require('../src/common');
const { randomUUID } = require('node:crypto');
const { decode } = require('../src/event');
const fs = require('node:fs');
async function main() {
  const [service, partition, offset, action] = process.argv.slice(2);
  if (
    !['analytics', 'fraud'].includes(service) ||
    !/^\d+$/.test(partition) ||
    !/^\d+$/.test(offset) ||
    !['inspect', 'submit'].includes(action)
  )
    throw Error('usage: repair.js analytics|fraud PARTITION OFFSET inspect|submit');
  const pool = db();
  const result = await pool.query(
    'SELECT * FROM quarantine WHERE service=$1 AND partition_id=$2 AND kafka_offset=$3',
    [service, partition, offset],
  );
  await pool.end();
  if (result.rowCount !== 1) throw Error('Unknown or ambiguous source');
  const row = result.rows[0];
  const reader = kafka('repair').consumer({
    groupId: 'repair-' + randomUUID(),
    maxWaitTimeInMs: 250,
  });
  let found;
  await reader.connect();
  await reader.subscribe({ topic: dlq, fromBeginning: true });
  await reader.run({
    autoCommit: false,
    eachMessage: async ({ partition: p, message }) => {
      if (p === row.dlq_partition && message.offset === row.dlq_offset)
        found = JSON.parse(message.value.toString());
    },
  });
  for (let i = 0; i < 120 && !found; i++) await sleep(250);
  await reader.disconnect();
  if (!found || found.id !== [service, row.source_topic, partition, offset].join(':'))
    throw Error('Record unavailable or expired');
  const raw = Buffer.from(found.raw_base64 || '', 'base64').toString();
  if (action === 'inspect') {
    console.log(JSON.stringify({ source: found.source, reason: found.reason, raw }, null, 2));
    return;
  }
  let original;
  try {
    original = JSON.parse(raw);
  } catch {}
  const fixed = decode(fs.readFileSync(0, 'utf8'), found.key);
  if (
    !original?.event_id ||
    fixed.event_id !== original.event_id ||
    original.account_id !== fixed.account_id
  )
    throw Error('Automatic resubmission requires intact, unchanged identities and key');
  const response = await fetch('http://127.0.0.1:3000/events', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(fixed),
  });
  if (!response.ok) throw Error(await response.text());
  console.log(await response.text());
}
main().catch(fatal);
