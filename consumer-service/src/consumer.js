const amqp = require('amqplib');
const { pool } = require('./db');

const brokerUrl = process.env.BROKER_URL;
if (!brokerUrl) {
  throw new Error('BROKER_URL is required');
}

const EXCHANGE = 'order_events_exchange';
const QUEUE = 'order_events_queue';
const ROUTING_KEY = 'order-events';

function hourStart(timestamp) {
  const date = new Date(timestamp);
  date.setUTCMinutes(0, 0, 0);
  return date.toISOString();
}

async function processOrderCreated(event) {
  const eventId = event.eventId;
  const timestamp = new Date(event.timestamp);
  const orderTotal = Number(event.total);

  const { rows: alreadyProcessed } = await pool.query(
    'SELECT 1 FROM processed_events WHERE event_id = $1',
    [eventId]
  );
  if (alreadyProcessed.length > 0) {
    return;
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    for (const item of event.items) {
      await client.query(
        `INSERT INTO product_sales_view (product_id, total_quantity_sold, total_revenue, order_count)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (product_id) DO UPDATE SET
           total_quantity_sold = product_sales_view.total_quantity_sold + EXCLUDED.total_quantity_sold,
           total_revenue = product_sales_view.total_revenue + EXCLUDED.total_revenue,
           order_count = product_sales_view.order_count + EXCLUDED.order_count`,
        [item.productId, item.quantity, item.price * item.quantity, 1]
      );

      await client.query(
        `INSERT INTO category_metrics_view (category_name, total_revenue, total_orders)
         VALUES ($1, $2, $3)
         ON CONFLICT (category_name) DO UPDATE SET
           total_revenue = category_metrics_view.total_revenue + EXCLUDED.total_revenue,
           total_orders = category_metrics_view.total_orders + EXCLUDED.total_orders`,
        [item.category, item.price * item.quantity, 1]
      );
    }

    await client.query(
      `INSERT INTO customer_ltv_view (customer_id, total_spent, order_count, last_order_date)
       VALUES ($1, $2, $3, $4)
       ON CONFLICT (customer_id) DO UPDATE SET
         total_spent = customer_ltv_view.total_spent + EXCLUDED.total_spent,
         order_count = customer_ltv_view.order_count + EXCLUDED.order_count,
         last_order_date = GREATEST(customer_ltv_view.last_order_date, EXCLUDED.last_order_date)`,
      [event.customerId, orderTotal, 1, timestamp]
    );

    const hourTimestamp = hourStart(timestamp);
    await client.query(
      `INSERT INTO hourly_sales_view (hour_timestamp, total_orders, total_revenue)
       VALUES ($1, $2, $3)
       ON CONFLICT (hour_timestamp) DO UPDATE SET
         total_orders = hourly_sales_view.total_orders + EXCLUDED.total_orders,
         total_revenue = hourly_sales_view.total_revenue + EXCLUDED.total_revenue`,
      [hourTimestamp, 1, orderTotal]
    );

    await client.query(
      'INSERT INTO processed_events (event_id, event_type, event_timestamp) VALUES ($1, $2, $3)',
      [eventId, 'OrderCreated', timestamp]
    );

    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK');
    throw error;
  } finally {
    client.release();
  }
}

async function startConsumer() {
  const connection = await amqp.connect(brokerUrl);
  const channel = await connection.createChannel();
  await channel.assertExchange(EXCHANGE, 'topic', { durable: true });
  await channel.assertQueue(QUEUE, { durable: true });
  await channel.bindQueue(QUEUE, EXCHANGE, ROUTING_KEY);
  channel.prefetch(1);

  console.log('Consumer connected, waiting for events...');

  await channel.consume(QUEUE, async (msg) => {
    if (!msg) {
      return;
    }
    try {
      const payload = JSON.parse(msg.content.toString());
      if (payload.eventType === 'OrderCreated') {
        await processOrderCreated(payload);
      }
      channel.ack(msg);
    } catch (error) {
      console.error('Consumer failed', error);
      channel.nack(msg, false, false);
    }
  });
}

module.exports = {
  startConsumer,
};