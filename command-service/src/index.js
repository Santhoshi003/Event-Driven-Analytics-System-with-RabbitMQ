require('dotenv').config();
const express = require('express');
const bodyParser = require('express').json;
const { pool, initializeSchema } = require('./db');
const { startPoller } = require('./poller');

const app = express();
const port = process.env.PORT || 8080;

app.use(bodyParser());

app.post('/api/products', async (req, res) => {
  const { name, category, price, stock } = req.body;
  if (!name || !category || typeof price !== 'number' || typeof stock !== 'number') {
    return res.status(400).json({ message: 'Invalid product payload' });
  }

  try {
    const result = await pool.query(
      'INSERT INTO products (name, category, price, stock) VALUES ($1, $2, $3, $4) RETURNING id',
      [name, category, price, stock]
    );
    return res.status(201).json({ productId: result.rows[0].id });
  } catch (error) {
    console.error('Failed to create product', error);
    return res.status(500).json({ message: 'Failed to create product' });
  }
});

app.post('/api/orders', async (req, res) => {
  const { customerId, items } = req.body;
  if (typeof customerId !== 'number' || !Array.isArray(items) || items.length === 0) {
    return res.status(400).json({ message: 'Invalid order payload' });
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    const productIds = items.map((item) => item.productId);
    const productRows = await client.query(
      'SELECT id, price, stock, category FROM products WHERE id = ANY($1::int[])',
      [productIds]
    );

    if (productRows.rowCount !== items.length) {
      throw new Error('One or more products not found');
    }

    const productMap = new Map(productRows.rows.map((row) => [row.id, row]));
    let orderTotal = 0;

    for (const item of items) {
      if (typeof item.quantity !== 'number' || item.quantity <= 0) {
        throw new Error('Invalid quantity');
      }
      const product = productMap.get(item.productId);
      if (!product) {
        throw new Error('Product not found');
      }
      if (item.price !== Number(product.price)) {
        throw new Error('Item price does not match current product price');
      }
      if (product.stock < item.quantity) {
        throw new Error('Insufficient stock');
      }
      orderTotal += item.price * item.quantity;
    }

    const orderInsert = await client.query(
      'INSERT INTO orders (customer_id, total, status) VALUES ($1, $2, $3) RETURNING id, created_at',
      [customerId, orderTotal, 'CREATED']
    );
    const orderId = orderInsert.rows[0].id;
    const orderCreatedAt = orderInsert.rows[0].created_at;

    const insertItemText = 'INSERT INTO order_items (order_id, product_id, quantity, price) VALUES ($1, $2, $3, $4)';
    for (const item of items) {
      await client.query(insertItemText, [orderId, item.productId, item.quantity, item.price]);
      await client.query('UPDATE products SET stock = stock - $1 WHERE id = $2', [item.quantity, item.productId]);
    }

    const eventPayload = {
      eventType: 'OrderCreated',
      eventId: require('crypto').randomUUID(),
      orderId,
      customerId,
      items: items.map((item) => ({
        productId: item.productId,
        quantity: item.quantity,
        price: item.price,
        category: productMap.get(item.productId).category,
      })),
      total: orderTotal,
      timestamp: orderCreatedAt.toISOString(),
    };

    await client.query(
      'INSERT INTO outbox (topic, payload) VALUES ($1, $2)',
      ['order-events', eventPayload]
    );

    await client.query('COMMIT');
    return res.status(201).json({ orderId });
  } catch (error) {
    await client.query('ROLLBACK');
    console.error('Failed to create order', error.message || error);
    return res.status(400).json({ message: error.message || 'Failed to create order' });
  } finally {
    client.release();
  }
});

app.get('/health', async (req, res) => {
  try {
    await pool.query('SELECT 1');
    res.json({ status: 'ok' });
  } catch (error) {
    res.status(500).json({ status: 'error' });
  }
});

async function start() {
  await initializeSchema();
  app.listen(port, () => {
    console.log(`Command service listening on port ${port}`);
  });
  startPoller().catch((err) => {
    console.error('Outbox poller error', err);
    process.exit(1);
  });
}

start().catch((err) => {
  console.error('Failed to start command service', err);
  process.exit(1);
});
