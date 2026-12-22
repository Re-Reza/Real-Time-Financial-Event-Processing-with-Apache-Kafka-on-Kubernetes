'use strict';
const { fingerprint, InvalidEvent } = require('./event');

async function apply(pool, service, evt, meta) {
  const client = await pool.connect();
  const hash = fingerprint(evt);
  try {
    await client.query('BEGIN');
    const receipt = await client.query(
      `INSERT INTO receipts (service,event_id,account_id,sequence,payload_hash,amount,kind,
        occurred_at,worker,partition_id,kafka_offset)
       VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
       ON CONFLICT(service,event_id) DO NOTHING`,
      [
        service,
        evt.event_id,
        evt.account_id,
        evt.sequence,
        hash,
        evt.amount,
        evt.type,
        evt.occurred_at,
        meta.worker,
        meta.partition,
        meta.offset,
      ],
    );
    if (!receipt.rowCount) {
      const existing = await client.query(
        'SELECT payload_hash FROM receipts WHERE service=$1 AND event_id=$2',
        [service, evt.event_id],
      );
      if (existing.rows[0].payload_hash !== hash)
        throw new InvalidEvent('event_id payload conflict');
    } else if (service === 'analytics') {
      await client.query(
        `INSERT INTO account_totals(account_id,deposits,withdrawals,event_count)
         VALUES($1,$2,$3,1) ON CONFLICT(account_id) DO UPDATE SET
          deposits=account_totals.deposits+EXCLUDED.deposits,
          withdrawals=account_totals.withdrawals+EXCLUDED.withdrawals,
          event_count=account_totals.event_count+1`,
        [
          evt.account_id,
          evt.type === 'deposit' ? evt.amount : 0,
          evt.type === 'withdrawal' ? evt.amount : 0,
        ],
      );
    } else if (service === 'fraud') {
      const flagged =
        evt.type === 'withdrawal' && evt.amount >= Number(process.env.FRAUD_LIMIT || 10000000);
      await client.query('INSERT INTO fraud_results VALUES($1,$2,$3,$4,$5)', [
        evt.event_id,
        evt.account_id,
        evt.amount,
        flagged,
        flagged ? 'large_withdrawal' : 'normal',
      ]);
    } else throw Error('Invalid service');
    await client.query('COMMIT');
    return receipt.rowCount ? 'applied' : 'duplicate';
  } catch (e) {
    await client.query('ROLLBACK').catch(() => {});
    throw e;
  } finally {
    client.release();
  }
}
module.exports = { apply };
