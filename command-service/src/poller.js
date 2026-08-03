const amqp = require('amqplib');
const { pool } = require('./db');

const brokerUrl = process.env.BROKER_URL;
if (!brokerUrl) {
  throw new Error('BROKER_URL is required');
}

const POLL_INTERVAL_MS = 2000;
const BATCH_SIZE = 10;
const EXCHANGE = 'order_events_exchange';

async function publishEvent(channel, topic, payload) {
  await channel.assertExchange(EXCHANGE, 'topic', { durable: true });
  return channel.publish(EXCHANGE, topic, Buffer.from(JSON.stringify(payload)), {
    contentType: 'application/json',
    persistent: true,
  });
}

async function claimOutboxEvents(client) {
  const { rows } = await client.query(
    `WITH claimed AS (
       SELECT id
       FROM outbox
       WHERE published_at IS NULL
       ORDER BY created_at ASC
       LIMIT $1
       FOR UPDATE SKIP LOCKED
     )
     UPDATE outbox
     SET published_at = NOW()
     WHERE id IN (SELECT id FROM claimed)
     RETURNING id, topic, payload`,
    [BATCH_SIZE]
  );
  return rows;
}

async function startPoller() {
  const conn = await amqp.connect(brokerUrl);
  const channel = await conn.createChannel();

  while (true) {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const events = await claimOutboxEvents(client);
      await client.query('COMMIT');

      for (const row of events) {
        try {
          await publishEvent(channel, row.topic, row.payload);
        } catch (err) {
          console.error('Publish failed for outbox event', row.id, err);
          await client.query('UPDATE outbox SET published_at = NULL WHERE id = $1', [row.id]);
        }
      }

      await new Promise((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
    } catch (err) {
      console.error('Outbox poller error', err);
      try {
        await client.query('ROLLBACK');
      } catch (_) {}
      await new Promise((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
    } finally {
      client.release();
    }
  }
}

module.exports = {
  startPoller,
};
