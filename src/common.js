'use strict';
const { Kafka, logLevel } = require('kafkajs');
const { Pool } = require('pg');
const { hostname } = require('node:os');
const { setTimeout: sleep } = require('node:timers/promises');
const env = process.env;
const instance = env.INSTANCE || hostname();
const topic = env.TOPIC || 'financial.events.v1';
const dlq = env.DLQ || 'financial.dlq.v1';
const groups = { analytics: 'analytics-v1', fraud: 'fraud-v1' };
const brokers = (env.KAFKA_BROKERS || '127.0.0.1:19092,127.0.0.1:19192,127.0.0.1:19292').split(',');
function kafka(role) {
  return new Kafka({
    clientId: role + '-' + instance,
    brokers,
    logLevel: logLevel.WARN,
    connectionTimeout: 4000,
    requestTimeout: 30000,
    retry: { retries: 7, maxRetryTime: 5000 },
  });
}
const producerOptions = { idempotent: true, maxInFlightRequests: 1, allowAutoTopicCreation: false };
function db() {
  const pool = new Pool({ max: 6, connectionTimeoutMillis: 4000, statement_timeout: 7000 });
  pool.on('error', (e) => log('postgres_error', { error: e.message }));
  return pool;
}
function log(action, data = {}) {
  console.log(JSON.stringify({ time: new Date().toISOString(), instance, action, ...data }));
}
function fatal(e) {
  log('fatal', { error: e.stack || String(e) });
  process.exit(1);
}
function shutdown(close) {
  let stopping = false;
  async function stop() {
    if (stopping) return;
    stopping = true;
    setTimeout(() => process.exit(1), 25000).unref();
    try {
      await close();
      process.exit(0);
    } catch (e) {
      fatal(e);
    }
  }
  process.on('SIGTERM', stop);
  process.on('SIGINT', stop);
}
module.exports = {
  topic,
  dlq,
  groups,
  kafka,
  producerOptions,
  db,
  instance,
  log,
  fatal,
  sleep,
  shutdown,
};
