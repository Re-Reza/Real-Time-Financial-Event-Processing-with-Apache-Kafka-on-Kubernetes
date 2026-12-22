'use strict';
const express = require('express');
const { kafka, producerOptions, topic, log, fatal, shutdown } = require('./common');
const { decode, InvalidEvent } = require('./event');
const app = express();
const producer = kafka('producer').producer(producerOptions);
let ready = false;
app.use(express.json({ limit: '16kb' }));
app.get('/live', (_, res) => res.json({ alive: true }));
app.get('/ready', (_, res) => res.status(ready ? 200 : 503).json({ ready }));
app.post('/events', async (req, res) => {
  let evt;
  try {
    evt = decode(JSON.stringify(req.body), req.body?.account_id);
    const [record] = await producer.send({
      topic,
      acks: -1,
      messages: [{ key: evt.account_id, value: JSON.stringify(evt) }],
    });
    const result = {
      event_id: evt.event_id,
      key: evt.account_id,
      topic,
      partition: record.partition,
      offset: record.baseOffset,
    };
    log('ack', result);
    res.status(202).json(result);
  } catch (e) {
    if (e instanceof InvalidEvent) return res.status(400).json({ error: e.message });
    log('publish_error', { event_id: evt?.event_id, error: e.message });
    res
      .status(503)
      .json({ error: 'Acknowledgement unknown. Retry the identical event_id and payload.' });
  }
});
app.use((err, req, res, next) =>
  res.status(err.status === 413 ? 413 : 400).json({ error: 'Invalid JSON or body size' }),
);
async function start() {
  await producer.connect();
  ready = true;
  const server = app.listen(Number(process.env.PORT || 3000), '0.0.0.0', () => log('listening'));
  shutdown(async () => {
    ready = false;
    await new Promise((resolve) => server.close(resolve));
    await producer.disconnect();
  });
}
start().catch(fatal);
