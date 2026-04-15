require('dotenv').config({ path: __dirname + '/../.env' });

const sql = require('mssql');
const { Client } = require('pg');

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

const pgClient = new Client({
  host: process.env.PG_HOST,
  port: process.env.PG_PORT || 5432,
  user: process.env.PG_USER || 'postgres',
  password: process.env.PG_PASSWORD,
  database: process.env.PG_DATABASE || 'bnctoko'
});

async function migrate() {
  const BATCH_SIZE = 500;

  await sql.connect(sqlServerConfig);
  await pgClient.connect();

  console.log('✅ Connected');

  const request = new sql.Request();
  request.stream = true;

  let batch = [];
  let columns = null;
  let total = 0;

  await pgClient.query('BEGIN');

  request.on('row', async (row) => {
    request.pause();

    if (!columns) {
      columns = Object.keys(row);
    }

    batch.push(row);

    if (batch.length >= BATCH_SIZE) {
      await insertBatch(batch, columns);
      total += batch.length;
      console.log(`🚀 Processed: ${total}`);
      batch = [];
    }

    request.resume();
  });

  request.on('error', async (err) => {
    console.error('❌ ERROR:', err);
    await pgClient.query('ROLLBACK');
  });

  request.on('done', async () => {
    try {
      if (batch.length > 0) {
        await insertBatch(batch, columns);
        total += batch.length;
      }

      await pgClient.query('COMMIT');
      console.log(`🎉 DONE! Total: ${total}`);
    } catch (err) {
      console.error('❌ FINAL ERROR:', err);
      await pgClient.query('ROLLBACK');
    } finally {
      await sql.close();
      await pgClient.end();
    }
  });

  // =========================
  // QUERY SQL SERVER
  // =========================
  request.query('SELECT * FROM sync_penjualan_backup where convert(varchar,tanggal_penjualan,23)= convert(varchar,getdate()-1,23)');

  // =========================
  // UPSERT FUNCTION
  // =========================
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
      INSERT INTO sync_penjualan_backup (${columns.join(',')})
      VALUES ${values.join(',')}
      ON CONFLICT (id,kode_customer,id_penjualan) DO NOTHING
    `;

    await pgClient.query(query, params);
  }
}

migrate();