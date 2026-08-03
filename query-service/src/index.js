require('dotenv').config();
const express = require('express');
const { pool, initializeSchema } = require('./db');

const app = express();
const port = process.env.PORT || 8081;

app.get('/api/analytics/products/:productId/sales', async (req, res) => {
  const productId = Number(req.params.productId);
  if (!Number.isInteger(productId)) {
    return res.status(400).json({ message: 'Invalid productId' });
  }

  try {
    const { rows } = await pool.query(
      'SELECT product_id, total_quantity_sold, total_revenue, order_count FROM product_sales_view WHERE product_id = $1',
      [productId]
    );
    if (rows.length === 0) {
      return res.status(404).json({ message: 'Product analytics not found' });
    }
    const row = rows[0];
    return res.json({
      productId: row.product_id,
      totalQuantitySold: Number(row.total_quantity_sold),
      totalRevenue: Number(row.total_revenue),
      orderCount: Number(row.order_count),
    });
  } catch (error) {
    console.error('Failed to fetch product analytics', error);
    return res.status(500).json({ message: 'Failed to fetch analytics' });
  }
});

app.get('/api/analytics/categories/:category/revenue', async (req, res) => {
  const category = req.params.category;
  try {
    const { rows } = await pool.query(
      'SELECT category_name, total_revenue, total_orders FROM category_metrics_view WHERE category_name = $1',
      [category]
    );
    if (rows.length === 0) {
      return res.status(404).json({ message: 'Category analytics not found' });
    }
    const row = rows[0];
    return res.json({
      category: row.category_name,
      totalRevenue: Number(row.total_revenue),
      totalOrders: Number(row.total_orders),
    });
  } catch (error) {
    console.error('Failed to fetch category analytics', error);
    return res.status(500).json({ message: 'Failed to fetch analytics' });
  }
});

app.get('/api/analytics/customers/:customerId/lifetime-value', async (req, res) => {
  const customerId = Number(req.params.customerId);
  if (!Number.isInteger(customerId)) {
    return res.status(400).json({ message: 'Invalid customerId' });
  }

  try {
    const { rows } = await pool.query(
      'SELECT customer_id, total_spent, order_count, last_order_date FROM customer_ltv_view WHERE customer_id = $1',
      [customerId]
    );
    if (rows.length === 0) {
      return res.status(404).json({ message: 'Customer analytics not found' });
    }
    const row = rows[0];
    return res.json({
      customerId: row.customer_id,
      totalSpent: Number(row.total_spent),
      orderCount: Number(row.order_count),
      lastOrderDate: row.last_order_date ? row.last_order_date.toISOString() : null,
    });
  } catch (error) {
    console.error('Failed to fetch customer analytics', error);
    return res.status(500).json({ message: 'Failed to fetch analytics' });
  }
});

app.get('/api/analytics/sync-status', async (req, res) => {
  try {
    const { rows } = await pool.query(
      'SELECT event_timestamp, processed_at FROM processed_events ORDER BY processed_at DESC LIMIT 1'
    );
    if (rows.length === 0) {
      return res.json({ lastProcessedEventTimestamp: null, lagSeconds: null });
    }
    const last = rows[0];
    const now = new Date();
    const lastProcessedEventTimestamp = last.event_timestamp.toISOString();
    const lagSeconds = (now - last.processed_at) / 1000;
    return res.json({ lastProcessedEventTimestamp, lagSeconds });
  } catch (error) {
    console.error('Failed to fetch sync status', error);
    return res.status(500).json({ message: 'Failed to fetch sync status' });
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
    console.log(`Query service listening on port ${port}`);
  });
}

start().catch((err) => {
  console.error('Failed to start query service', err);
  process.exit(1);
});