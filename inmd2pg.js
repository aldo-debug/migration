require('dotenv').config({ path: __dirname + '/../.env' });

const sql = require('mssql');
const { Client } = require('pg');
const cron = require('node-cron');

// =======================
// CONFIG
// =======================

// SQL Server
const sqlServerConfig = {
  user: process.env.DB_USER,
  password: process.env.DB_PASSWORD,
  server: process.env.DB_SERVER2,
  database: process.env.DB_DATABASE,
  port: process.env.DB_PORT2 || 11433,
  options: {
    encrypt: false,
    trustServerCertificate: true
  }
};

// PostgreSQL
const pgClient = new Client({
  host: process.env.PG_HOST,
  port: process.env.PG_PORT || 5432,
  user: process.env.PG_USER || 'postgres',
  password: process.env.PG_PASSWORD,
  database: process.env.PG_DATABASE || 'bnctoko'
});

// =======================
// FLAG ANTI DOUBLE RUN
// =======================
let isRunning = false;

// =======================
// MIGRATION
// =======================
async function migrate() {
  if (isRunning) {
    console.log('⛔ Skip: masih berjalan');
    return;
  }

  isRunning = true;

  const BATCH_SIZE = 500;

  let sqlConn;

  try {
    sqlConn = await sql.connect(sqlServerConfig);

    // reconnect PG jika putus
    if (!pgClient._connected) {
      await pgClient.connect();
    }

    console.log('✅ Connected');

    const request = new sql.Request();
    request.stream = true;

    let batch = [];
    let columns = null;
    let total = 0;

    await pgClient.query(`
  DELETE FROM perintah_mutasi_md
  WHERE CAST(tanggal_instruksi AS DATE) = CURRENT_DATE
`);


    await pgClient.query('BEGIN');

    request.on('row', async (row) => {
      request.pause();

      try {
        if (!columns) columns = Object.keys(row);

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

        await pgClient.query('COMMIT');

        console.log('🎉 DONE TOTAL:', total);
      } catch (err) {
        console.error('❌ FINAL ERROR:', err);
        await pgClient.query('ROLLBACK');
      } finally {
        await sql.close();
        isRunning = false;
      }
    });

    request.query(`
      SELECT tanggal_instruksi, id_perintah_mutasi, kode_toko, kode_toko_tujuan, kode_extend, qty, create_date, status, id_mutasi_edp, id_mutasi_mba, barcode, reason
      FROM perintah_mutasi_md
      WHERE CONVERT(varchar, tanggal_instruksi, 23) = CONVERT(varchar, GETDATE(), 23)
    `);

    // =======================
    // UPSERT BATCH FUNCTION
    // =======================
    async function insertBatch(rows, columns) {
      const values = [];
      const params = [];

      rows.forEach((row) => {
        const placeholders = columns.map((_, i) => `$${params.length + i + 1}`);
        values.push(`(${placeholders.join(',')})`);

        for (const col of columns) {
          let val = row[col];

          if (typeof val === 'boolean') {
            val = val ? 1 : 0;
          }

          params.push(val ?? null);
        }
      });

      const updateFields = columns
        .filter(c => c !== 'id_outbound_gudang_ho')
        .map(col => `${col} = EXCLUDED.${col}`)
        .join(', ');

      const query = `
        INSERT INTO perintah_mutasi_md (${columns.join(',')})
        VALUES ${values.join(',')}
      `;

      await pgClient.query(query, params);
    }

  } catch (err) {
    console.error('❌ FATAL ERROR:', err);
    isRunning = false;
  }
}

// =======================
// CRON JOB (SETIAP 2 MENIT)
// =======================
cron.schedule('*/2 * * * *', async () => {
  console.log('⏱ CRON TRIGGER:', new Date().toISOString());
  await migrate();
});

// =======================
// FIRST RUN
// =======================
migrate();