'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { handler } = require('../src/handler');
const input = {
  topic: 'test',
  partition: 1,
  heartbeat: async () => {},
  message: {
    offset: '9007199254740993',
    key: 'a',
    value: JSON.stringify({
      event_id: 'e',
      account_id: 'a',
      sequence: 1,
      amount: 1,
      type: 'deposit',
      currency: 'IRR',
      occurred_at: '2026-01-01T00:00:00.000Z',
    }),
  },
};
function fixture(overrides) {
  const calls = [];
  const run = handler({
    service: 'analytics',
    worker: 'one',
    log: () => {},
    delay: async () => {},
    apply: async () => calls.push('write'),
    isolate: async () => calls.push('dlq'),
    commit: async ([x]) => calls.push(x.offset),
    ...overrides,
  });
  return { calls, run };
}
test('commit only after persistence, preserve 64-bit offset', async () => {
  const { run, calls } = fixture();
  await run(input);
  assert.deepEqual(calls, ['write', '9007199254740994']);
});
test('recover on third try', async () => {
  let tries = 0;
  const { run, calls } = fixture({
    apply: async () => {
      if (++tries < 3) throw Error('retry');
    },
  });
  await run(input);
  assert.equal(tries, 3);
  assert.equal(calls.length, 1);
});
test('no commit and no DLQ on database outage', async () => {
  let tries = 0;
  const { run, calls } = fixture({
    apply: async () => {
      tries++;
      throw Error('offline');
    },
  });
  await assert.rejects(run(input), /offline/);
  assert.equal(tries, 3);
  assert.deepEqual(calls, []);
});
const bad = { ...input, message: { ...input.message, value: '{' } };
test('poison record isolated before commit', async () => {
  const { run, calls } = fixture();
  await run(bad);
  assert.deepEqual(calls, ['dlq', '9007199254740994']);
});
test('DLQ outage leaves source offset unchanged', async () => {
  const { run, calls } = fixture({
    isolate: async () => {
      throw Error('no DLQ');
    },
  });
  await assert.rejects(run(bad), /no DLQ/);
  assert.deepEqual(calls, []);
});
test('crash between DB commit and offset commit replays safely with idempotent store', async () => {
  const applied = new Set();
  let effects = 0;
  const apply = async (evt) => {
    if (!applied.has(evt.event_id)) {
      applied.add(evt.event_id);
      effects++;
    }
  };
  await assert.rejects(
    fixture({
      apply,
      commit: async () => {
        throw Error('crash');
      },
    }).run(input),
  );
  const { run, calls } = fixture({ apply });
  await run(input);
  assert.equal(effects, 1);
  assert.equal(calls.length, 1);
});
