
'use strict';
const { createHash } = require('node:crypto');

class InvalidEvent extends Error {}

function check(condition, reason) {
  if (!condition) throw new InvalidEvent(reason);
}

const fields = [
  'event_id',
  'account_id',
  'type',
  'amount',
  'currency',
  'occurred_at',
  'sequence'
];

const identifier = /^[A-Za-z0-9_-]{1,80}$/;

function validId(id) {
  return typeof id === 'string' && identifier.test(id);
}

function decode(value, key) {
  let obj;

  try {
    obj = JSON.parse(value?.toString());
  } catch {
    throw new InvalidEvent('invalid JSON');
  }

  check(
    obj && typeof obj === 'object' && !Array.isArray(obj),
    'expected an object'
  );

  check(
    Object.keys(obj).every((k) => fields.includes(k)),
    'unknown field'
  );

  check(validId(obj.event_id), 'invalid event_id');
  check(validId(obj.account_id), 'invalid account_id');

  check(
    key?.toString() === obj.account_id,
    'key must equal account_id'
  );

  check(
    ['deposit', 'withdrawal'].includes(obj.type),
    'invalid type'
  );

  check(
    Number.isSafeInteger(obj.amount) && obj.amount > 0,
    'amount must be positive integer IRR'
  );

  check(obj.currency === 'IRR', 'expected IRR');

  check(
    Number.isSafeInteger(obj.sequence) && obj.sequence > 0,
    'invalid sequence'
  );

  check(
    typeof obj.occurred_at === 'string',
    'expected UTC ISO timestamp with milliseconds'
  );

  const timestamp = new Date(obj.occurred_at);

  check(
    Number.isFinite(timestamp.getTime()) &&
      timestamp.toISOString() === obj.occurred_at &&
      timestamp.getUTCFullYear() >= 1 &&
      timestamp.getUTCFullYear() <= 9999,
    'expected UTC ISO timestamp with milliseconds'
  );

  return Object.fromEntries(
    fields.map((k) => [k, obj[k]])
  );
}

function fingerprint(event) {
  return createHash('sha256')
    .update(JSON.stringify(event))
    .digest('hex');
}

module.exports = {
  decode,
  fingerprint,
  InvalidEvent,
  validId
};
