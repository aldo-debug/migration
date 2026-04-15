require('dotenv').config({ path: __dirname + '/../.env' });

const sql = require('mssql');
const { Client } = require('pg');

// =======================
// CONFIG
// =======================

// SQL Server
const sqlServerConfig = {
  user: process.env.DB_USER,
  password: process.env.DB_PASSWORD,
  server: process.env.DB_SERVER,
  database: process.env.DB_DATABASE,
  options: {
    encrypt: false,
    trustServerCertificate: true
  }
};

// PostgreSQL
const pgClient = new Client({
  host: process.env.PG_HOST, // ✅ FIX
  port: process.env.PG_PORT || 5432,
  user: process.env.PG_USER || 'postgres',
  password: process.env.PG_PASSWORD,
  database: process.env.PG_DATABASE || 'bnctoko'
});

// =======================
// MIGRATION
// =======================

async function migrate() {
  const BATCH_SIZE = 500;

  try {
    await sql.connect(sqlServerConfig);
    await pgClient.connect();

    console.log('✅ Connected');

    // 🔥 Kosongkan tabel dulu
    await pgClient.query(
      'TRUNCATE TABLE order_tiktok_items RESTART IDENTITY CASCADE'
    );
    console.log('🧹 Table order_tiktok_items cleared');

    const request = new sql.Request();
    request.stream = true;

    let batch = [];
    let columns = null;
    let total = 0;

    await pgClient.query('BEGIN');

    request.on('row', async (row) => {
      request.pause();

      try {
        if (!columns) {
          columns = Object.keys(row);
        }

        batch.push(row);

        if (batch.length >= BATCH_SIZE) {
          await insertBatch(batch, columns);
          total += batch.length;
          console.log(`🚀 Inserted: ${total}`);
          batch = [];
        }
      } catch (err) {
        console.error('❌ INSERT ERROR:', err);
        await pgClient.query('ROLLBACK');
      }

      request.resume();
    });

    request.on('error', async (err) => {
      console.error('❌ STREAM ERROR:', err);
      await pgClient.query('ROLLBACK');
    });

    request.on('done', async () => {
      try {
        if (batch.length > 0) {
          await insertBatch(batch, columns);
          total += batch.length;
        }

        console.log('🔥 BEFORE COMMIT');
        await pgClient.query('COMMIT');
        console.log('🎉 AFTER COMMIT');

        console.log(`✅ DONE! Total inserted: ${total}`);
      } catch (err) {
        console.error('❌ FINAL ERROR:', err);
        await pgClient.query('ROLLBACK');
      } finally {
        await sql.close();
        await pgClient.end();
      }
    });

    request.query('SELECT order_id, line_item_id, product_id, product_name, sku_id, sku_name, sku_image, sale_price, original_price, seller_sku, seller_discount, platform_discount, buyer_service_fee, package_id, package_status, tracking_number, shipping_provider_name, created_at, updated_at, currency, sku_count FROM order_tiktok_items where line_item_id is not null');

    // =======================
    // INSERT BATCH FUNCTION
    // =======================
    async function insertBatch(rows, columns) {
      const values = [];
      const params = [];

      rows.forEach((row, rowIndex) => {
        const baseIndex = rowIndex * columns.length;

        const placeholders = columns.map(
          (_, colIndex) => `$${baseIndex + colIndex + 1}`
        );

        values.push(`(${placeholders.join(',')})`);
        params.push(...columns.map(col => row[col]));
      });

      const query = `
        INSERT INTO order_tiktok_items (${columns.join(',')})
        VALUES ${values.join(',')}
      `;

      await pgClient.query(query, params);
    }
  } catch (err) {
    console.error('❌ FATAL ERROR:', err);
  }
}

// RUN
migrate();