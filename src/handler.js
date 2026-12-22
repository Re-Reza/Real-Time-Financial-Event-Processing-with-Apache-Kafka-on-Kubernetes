'use strict';
const { decode, InvalidEvent } = require('./event');
const { sleep } = require('./common');

function handler({ apply, isolate, commit, log, worker, service, delay = sleep }) {
  return async ({ topic, partition, message, heartbeat }) => {
    const meta = { topic, partition, offset: message.offset, worker, service };
    let result, evt;
    for (let attempt = 1; attempt <= 3; attempt++) {
      try {
        evt = decode(message.value, message.key);
        result = await apply(evt, meta);
        break;
      } catch (e) {
        log('processing_error', { ...meta, attempt, error: e.message });
        if (e instanceof InvalidEvent) {
          await isolate(message, meta, e.message);
          result = 'quarantined';
          break;
        }
        if (attempt === 3) throw e;
        await delay(250 * 2 ** (attempt - 1));
        await heartbeat();
      }
    }
    const next = (BigInt(meta.offset) + 1n).toString();
    await commit([{ topic, partition, offset: next }]);
    log(result, { ...meta, event_id: evt?.event_id, next });
  };
}
module.exports = { handler };
