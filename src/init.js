'use strict';
const fs = require('node:fs');
const { kafka, topic, dlq, db, log, fatal, sleep } = require('./common');
async function init() {
  const admin = kafka('init').admin();
  const pool = db();
  await admin.connect();
  const names = [topic, dlq];
  for (let i = 0; i < 60; i++) {
    if ((await admin.describeCluster()).brokers.length >= 3) break;
    await sleep(2000);
  }
  await admin.createTopics({
    waitForLeaders: true,
    topics: names.map((name) => ({
      topic: name,
      numPartitions: 3,
      replicationFactor: 3,
      configEntries: [
        { name: 'min.insync.replicas', value: '2' },
        { name: 'retention.ms', value: '604800000' },
      ],
    })),
  });
  const metadata = await admin.fetchTopicMetadata({ topics: names });
  for (const t of metadata.topics) {
    if (t.partitions.length !== 3 || t.partitions.some((p) => p.replicas.length !== 3))
      throw Error('Incompatible existing topic ' + t.name);
    log('topic_ready', t);
  }
  await pool.query(fs.readFileSync(__dirname + '/schema.sql', 'utf8'));
  log('database_ready');
  await admin.disconnect();
  await pool.end();
}
init().catch(fatal);
