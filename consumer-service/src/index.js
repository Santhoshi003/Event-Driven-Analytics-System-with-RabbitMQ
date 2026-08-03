require('dotenv').config();
const express = require('express');
const { initializeSchema } = require('./db');
const { startConsumer } = require('./consumer');

const app = express();
const port = process.env.PORT || 8082;

app.get('/health', (req, res) => {
  res.json({ status: 'ok' });
});

async function start() {
  await initializeSchema();
  app.listen(port, () => {
    console.log(`Consumer service health endpoint listening on port ${port}`);
  });
  startConsumer().catch((err) => {
    console.error('Failed to start consumer service', err);
    process.exit(1);
  });
}

start().catch((err) => {
  console.error('Failed to start consumer service', err);
  process.exit(1);
});