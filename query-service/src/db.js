const { Pool } = require('pg');

const connectionString = process.env.READ_DATABASE_URL;
if (!connectionString) {
  throw new Error('READ_DATABASE_URL is required');
}

const pool = new Pool({ connectionString });

async function initializeSchema() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS product_sales_view (
      product_id INTEGER PRIMARY KEY,
      total_quantity_sold INTEGER NOT NULL DEFAULT 0,
      total_revenue NUMERIC(18,2) NOT NULL DEFAULT 0,
      order_count INTEGER NOT NULL DEFAULT 0
    );

    CREATE TABLE IF NOT EXISTS category_metrics_view (
      category_name TEXT PRIMARY KEY,
      total_revenue NUMERIC(18,2) NOT NULL DEFAULT 0,
      total_orders INTEGER NOT NULL DEFAULT 0
    );

    CREATE TABLE IF NOT EXISTS customer_ltv_view (
      customer_id INTEGER PRIMARY KEY,
      total_spent NUMERIC(18,2) NOT NULL DEFAULT 0,
      order_count INTEGER NOT NULL DEFAULT 0,
      last_order_date TIMESTAMPTZ NULL
    );

    CREATE TABLE IF NOT EXISTS hourly_sales_view (
      hour_timestamp TIMESTAMPTZ PRIMARY KEY,
      total_orders INTEGER NOT NULL DEFAULT 0,
      total_revenue NUMERIC(18,2) NOT NULL DEFAULT 0
    );

    CREATE TABLE IF NOT EXISTS processed_events (
      event_id UUID PRIMARY KEY,
      event_type TEXT NOT NULL,
      processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      event_timestamp TIMESTAMPTZ NOT NULL
    );
  `);
}

module.exports = {
  pool,
  initializeSchema,
};