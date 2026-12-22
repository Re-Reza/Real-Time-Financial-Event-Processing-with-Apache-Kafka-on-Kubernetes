'use strict';
const fs = require('node:fs');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { AssignerProtocol } = require('kafkajs');
const { kafka, topic, dlq, groups, db, sleep, log, fatal } = require('../src/common');
const { fingerprint, decode } = require('../src/event');
const [action, run, arg] = process.argv.slice(2);
assert.match(run || '', /^[a-z0-9-]{1,36}$/);
const base = '/tmp/iust-' + run;
const client = kafka('evidence');
const admin = client.admin();
const pool = db();
const api = 'http://127.0.0.1:3000/events';
const ids = Object.values(groups);
const query = async (sql, params = []) => (await pool.query(sql, params)).rows;
const limit = Number(process.env.FRAUD_LIMIT || 10000000);
function make(i, n = 1, account = i) {
  return {
    event_id: run + '-e' + i,
    account_id: run + '-a' + account,
    sequence: n,
    amount: i % 3 === 0 ? limit : 1000 + i,
    type: i % 2 === 0 ? 'withdrawal' : 'deposit',
    currency: 'IRR',
    occurred_at: new Date().toISOString(),
  };
}
async function until(description, task, ms = 120000) {
  const end = Date.now() + ms;
  do {
    const ok = await task();
    if (ok) return ok;
    await sleep(500);
  } while (Date.now() < end);
  throw Error('Timed out waiting for ' + description);
}
async function send(evt) {
  for (let i = 0; i < 6; i++) {
    const response = await fetch(api, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(evt),
      signal: AbortSignal.timeout(60000),
    }).catch(() => null);
    if (response?.status === 202) {
      const ack = await response.json();
      assert.equal(ack.event_id, evt.event_id);
      assert.equal(ack.key, evt.account_id);
      assert.match(ack.offset, /^\d+$/);
      return { evt, ...ack };
    }
    if (response?.status === 400) throw Error(await response.text());
    await sleep(500);
  }
  throw Error('No ACK ' + evt.event_id);
}
async function group(size) {
  const g = await until('analytics members ' + size, async () => {
    const [g] = (await admin.describeGroups([groups.analytics])).groups;
    return g.members.length === size && (!size || g.state === 'Stable') && g;
  });
  const members = g.members.map((m) => ({
    client: m.clientId,
    partitions: AssignerProtocol.MemberAssignment.decode(m.memberAssignment).assignment[topic],
  }));
  if (size) assert.deepEqual(members.flatMap((m) => m.partitions).sort(), [0, 1, 2]);
  log('group', { state: g.state, members });
}
async function replicas(n) {
  const topics = await until('ISR ' + n, async () => {
    const { topics } = await admin.fetchTopicMetadata({ topics: [topic, dlq] });
    return (
      topics.length === 2 &&
      topics.every(
        (t) =>
          t.partitions.length === 3 &&
          t.partitions.every(
            (p) =>
              p.replicas.length === 3 &&
              p.isr.length === n &&
              p.isr.includes(p.leader) &&
              (n !== 2 || !p.isr.includes(2)),
          ),
      ) &&
      topics
    );
  });
  log('replicas', { topics });
}
async function offsets() {
  const ends = await admin.fetchTopicOffsets(topic);
  const state = {};
  for (const id of ids) {
    const [result] = await admin.fetchOffsets({ groupId: id, topics: [topic] });
    state[id] = ends
      .map(({ partition, high, low }) => {
        const offset = result.partitions.find((p) => p.partition === partition)?.offset || '-1';
        return { partition, low, high, offset };
      })
      .sort((a, b) => a.partition - b.partition);
  }
  return state;
}
async function caughtUp() {
  const state = await until(
    'zero lag',
    async () => {
      const s = await offsets();
      return (
        Object.values(s)
          .flat()
          .every((p) => p.offset === p.high || (p.high === p.low && p.offset === '-1')) && s
      );
    },
    240000,
  );
  log('offsets', { state });
  return state;
}
async function verify(acks, parallel = false) {
  await caughtUp();
  const events = new Map(acks.map((a) => [a.event_id, a.evt]));
  const rows = await query(
    `SELECT service,event_id,account_id,sequence,worker,partition_id,
    kafka_offset,payload_hash FROM receipts WHERE starts_with(event_id,$1) ORDER BY apply_no`,
    [run + '-'],
  );
  const totals = await query('SELECT * FROM account_totals WHERE starts_with(account_id,$1)', [
    run + '-',
  ]);
  const fraud = await query('SELECT * FROM fraud_results WHERE starts_with(event_id,$1)', [
    run + '-',
  ]);
  const expected = new Map();
  for (const evt of events.values()) {
    const item = expected.get(evt.account_id) || { deposits: 0n, withdrawals: 0n, event_count: 0n };
    item[evt.type + 's'] += BigInt(evt.amount);
    item.event_count++;
    expected.set(evt.account_id, item);
  }
  assert.equal(totals.length, expected.size);
  for (const t of totals)
    for (const [key, value] of Object.entries(expected.get(t.account_id)))
      assert.equal(t[key], String(value));
  assert.equal(fraud.length, events.size);
  for (const f of fraud) {
    const e = events.get(f.event_id);
    assert.equal(f.flagged, e.type === 'withdrawal' && e.amount >= limit);
    assert.equal(f.amount, String(e.amount));
  }
  const workers = {};
  for (const service of Object.keys(groups)) {
    const subset = rows.filter((x) => x.service === service);
    assert.equal(subset.length, events.size);
    workers[service] = {};
    for (const row of subset) {
      const evt = events.get(row.event_id);
      assert.equal(row.payload_hash, fingerprint(decode(JSON.stringify(evt), evt.account_id)));
      const worker = (workers[service][row.worker] ??= {});
      worker[row.partition_id] = (worker[row.partition_id] || 0) + 1;
    }
  }
  if (parallel) assert.equal(Object.keys(workers.analytics).length, 2);
  log('database_checked', {
    unique: events.size,
    receipts: rows.length,
    workers,
    flagged: fraud.filter((f) => f.flagged).length,
    sample: totals.sort((a, b) => a.account_id.localeCompare(b.account_id)).slice(0, 2),
  });
  return rows;
}
// Read actual retained records using a new, independent group.
async function readUntil(name, inspect, done) {
  const reader = client.consumer({ groupId: 'audit-' + randomUUID(), maxWaitTimeInMs: 300 });
  let error;
  await reader.connect();
  await reader.subscribe({ topic: name, fromBeginning: true });
  await reader.run({
    autoCommit: false,
    eachMessage: async ({ partition, message }) => {
      if (error) return;
      try {
        inspect(partition, message);
      } catch (e) {
        error = e;
      }
    },
  });
  try {
    await until('Kafka read-back', () => {
      if (error) throw error;
      return done();
    });
  } finally {
    await reader.disconnect();
  }
}
async function checkKafka(acks) {
  const wanted = new Map(acks.map((a) => [a.partition + ':' + a.offset, a]));
  assert.equal(wanted.size, acks.length);
  await readUntil(
    topic,
    (p, m) => {
      const key = p + ':' + m.offset;
      const a = wanted.get(key);
      if (!a) return;
      assert.equal(m.key.toString(), a.key);
      assert.deepEqual(JSON.parse(m.value.toString()), a.evt);
      wanted.delete(key);
    },
    () => wanted.size === 0,
  );
  log('acknowledged_read_back', { checked: acks.length, missing: wanted.size, sample: acks[0] });
}
async function dlqTest() {
  const bad = { ...make(1), amount: -1 };
  const pub = client.producer();
  await pub.connect();
  const [rec] = await pub.send({
    topic,
    acks: -1,
    messages: [{ key: bad.account_id, value: JSON.stringify(bad) }],
  });
  await pub.disconnect();
  const good = await send(make(2, 2, 1));
  assert.equal(good.partition, rec.partition);
  await verify([good]);
  const records = new Map();
  await readUntil(
    dlq,
    (p, m) => {
      const d = JSON.parse(m.value.toString());
      if (
        d.source.partition === rec.partition &&
        d.source.offset === rec.baseOffset &&
        d.source.topic === topic
      ) {
        assert.deepEqual(JSON.parse(Buffer.from(d.raw_base64, 'base64')), bad);
        records.set(d.source.service, { ...d, dlq_partition: p, dlq_offset: m.offset });
      }
    },
    () => records.has('analytics') && records.has('fraud'),
  );
  const sql = await query(
    'SELECT * FROM quarantine WHERE source_topic=$1 AND partition_id=$2 AND kafka_offset=$3',
    [topic, rec.partition, rec.baseOffset],
  );
  assert.equal(sql.length, 2);
  log('dlq_inspected', { entries: sql, original: bad });
  const fixed = JSON.parse(Buffer.from(records.get('analytics').raw_base64, 'base64'));
  fixed.amount = 1500;
  // A correction is appended at the current end, never inserted into history.
  fixed.sequence = 3;
  await verify([good, await send(fixed)]);
}
async function load() {
  const end = Date.now() + 300000;
  const file = base + '.jsonl';
  fs.writeFileSync(file, '');
  for (let i = 1; Date.now() < end; i++) {
    const a = await send(make(i, Math.ceil(i / 12), i % 12));
    fs.appendFileSync(file, JSON.stringify(a) + '\n');
    if (fs.existsSync(base + '.stop')) return;
    await sleep(120);
  }
  throw Error('Load safety timeout');
}
const readAcks = () =>
  fs.existsSync(base + '.jsonl')
    ? fs
        .readFileSync(base + '.jsonl', 'utf8')
        .trim()
        .split('\n')
        .filter(Boolean)
        .map((s) => JSON.parse(s))
    : [];
async function progress() {
  const n = readAcks().length;
  const acks = await until('new acknowledgements', () => {
    const a = readAcks();
    return a.length >= n + 12 && a;
  });
  log('live_ack_progress', { phase: arg, from: n, to: acks.length, example: acks.at(-1) });
}
async function main() {
  if (action === 'load') return load();
  if (action === 'progress') return progress();
  if (action === 'stop') return fs.writeFileSync(base + '.stop', '');
  await admin.connect();
  switch (action) {
    case 'group':
      await group(+arg);
      break;
    case 'isr':
      await replicas(+arg);
      break;
    case 'parallel': {
      await group(2);
      const a = [];
      for (let i = 1; i <= 36; i++) a.push(await send(make(i)));
      await verify(a, true);
      await checkKafka(a);
      break;
    }
    case 'verify-load': {
      const a = readAcks();
      assert.ok(a.length >= 24);
      await verify(a);
      await checkKafka(a);
      break;
    }
    case 'repeat': {
      const evt = make(1);
      const a = [await send(evt), await send(evt), await send(evt)];
      await checkKafka(a);
      await verify(a);
      break;
    }
    case 'order': {
      const a = [];
      for (let n = 1; n <= 6; n++)
        for (let key = 1; key <= 5; key++) a.push(await send(make(n * 10 + key, n, key)));
      const rows = await verify(a);
      await checkKafka(a);
      for (const role of Object.keys(groups))
        for (let key = 1; key <= 5; key++) {
          const account = run + '-a' + key;
          const subset = rows.filter((r) => r.account_id === account && r.service === role);
          assert.deepEqual(
            subset.map((r) => +r.sequence),
            [1, 2, 3, 4, 5, 6],
          );
          assert.equal(new Set(subset.map((r) => r.partition_id)).size, 1);
          assert.ok(
            subset.every(
              (r, i) => !i || BigInt(r.kafka_offset) > BigInt(subset[i - 1].kafka_offset),
            ),
          );
          log('ordered', {
            role,
            account,
            partition: subset[0].partition_id,
            sequence: subset.map((r) => r.sequence),
            offsets: subset.map((r) => r.kafka_offset),
          });
        }
      break;
    }
    case 'invalid':
      await dlqTest();
      break;
    case 'seed': {
      const a = [];
      for (let i = 1; i <= 9; i++) a.push(await send(make(i)));
      await verify(a);
      fs.writeFileSync(base + '.seed', JSON.stringify({ a, state: await offsets() }));
      break;
    }
    case 'reset': {
      await group(0);
      const parts = (await admin.fetchTopicOffsets(topic)).map(({ partition, low }) => ({
        partition,
        offset: low,
      }));
      await admin.setOffsets({ groupId: groups.analytics, topic, partitions: parts });
      const state = await offsets();
      log('rewound', { state });
      assert.ok(state[groups.analytics].every((p) => p.offset === p.low));
      break;
    }
    case 'replayed': {
      await group(2);
      const { a, state } = JSON.parse(fs.readFileSync(base + '.seed'));
      await verify(a);
      assert.deepEqual(await offsets(), state);
      break;
    }
    case 'status':
      await group(2);
      await replicas(3);
      await caughtUp();
      break;
    default:
      throw Error('Unknown action ' + action);
  }
  await admin.disconnect();
}
const guard = setTimeout(() => fatal(Error('Probe timed out')), 360000);
main()
  .then(async () => {
    await pool.end();
    clearTimeout(guard);
  })
  .catch(fatal);
