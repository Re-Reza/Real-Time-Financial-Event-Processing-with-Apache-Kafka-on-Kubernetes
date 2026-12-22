
'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');

const {
  decode,
  fingerprint,
  InvalidEvent
} = require('../src/event');

const evt = {
  event_id: 'e1',
  account_id: 'a1',
  amount: 123,
  currency: 'IRR',
  type: 'withdrawal',
  sequence: 1,
  occurred_at: '2026-12-01T10:00:00.000Z',
};

const parse = (x) =>
  decode(
    Buffer.from(JSON.stringify(x)),
    Buffer.from('a1')
  );

test('fingerprint ignores JSON field order but captures amount', () => {
  const hash = fingerprint(parse(evt));

  assert.equal(
    hash,
    fingerprint(
      parse(
        Object.fromEntries(
          Object.entries(evt).reverse()
        )
      )
    )
  );

  assert.notEqual(
    hash,
    fingerprint(parse({ ...evt, amount: 124 }))
  );
});

test('bad syntax, tombstones and key mismatch', () => {
  for (const raw of [
    null,
    '{',
    '[]',
    'null',
    JSON.stringify(evt)
  ]) {
    assert.throws(
      () => decode(raw, 'a2'),
      InvalidEvent
    );
  }
});

for (const patch of [
  { amount: -1 },
  { amount: 0 },
  { amount: 1.75 },
  { amount: 2 ** 53 },
  { type: 'payment' },
  { currency: 'USD' },
  { sequence: 0 },
  { occurred_at: 'yesterday' },
  { occurred_at: null },
  { occurred_at: 0 },
  { occurred_at: ['2026-12-01T10:00:00.000Z'] },
  { occurred_at: { toString: null } },
  { occurred_at: { toString: 0, valueOf: 0 } },
  { occurred_at: undefined },
  { event_id: '' },
  { account_id: 23 },
  { extra: 1 },
]) {
  test('reject ' + JSON.stringify(patch), () =>
    assert.throws(
      () => parse({ ...evt, ...patch }),
      InvalidEvent
    )
  );
}
