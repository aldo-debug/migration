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
  const BATCH_SIZE = 300;

  try {
    await sql.connect(sqlServerConfig);
    await pgClient.connect();

    console.log('✅ Connected');

    const request = new sql.Request();
    request.stream = true;

    let batch = [];
    let total = 0;

    await pgClient.query('BEGIN');

    request.on('row', async (row) => {
      request.pause();

      try {
        batch.push(row);

        if (batch.length >= BATCH_SIZE) {
          await insertBatch(batch);
          total += batch.length;
          console.log(`🚀 Processed: ${total}`);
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
          await insertBatch(batch);
          total += batch.length;
        }

        await pgClient.query('COMMIT');

        console.log('🎉 DONE! Total:', total);
      } catch (err) {
        console.error('❌ FINAL ERROR:', err);
        await pgClient.query('ROLLBACK');
      } finally {
        await sql.close();
        await pgClient.end();
      }
    });

    // =======================
    // H-1 QUERY
    // =======================
    request.query(`
      SELECT *
      FROM cart_header_backup
      WHERE CAST(create_date AS DATE)
      = CAST(DATEADD(DAY, -1, GETDATE()) AS DATE)
    `);

    // =======================
    // INSERT + UPSERT
    // =======================
    async function insertBatch(rows) {
      const values = [];
      const params = [];

      rows.forEach((row, i) => {
        const base = i * 24;

        values.push(`(
          $${base + 1}, $${base + 2}, $${base + 3}, $${base + 4},
          $${base + 5}, $${base + 6}, $${base + 7}, $${base + 8},
          $${base + 9}, $${base + 10}, $${base + 11}, $${base + 12},
          $${base + 13}, $${base + 14}, $${base + 15}, $${base + 16},
          $${base + 17}, $${base + 18}, $${base + 19}, $${base + 20},
          $${base + 21}, $${base + 22}, $${base + 23}, $${base + 24}
        )`);

        params.push(
          row.id_penjualan,
          row.kode_toko,
          row.id_customer,
          row.bruto,
          row.potongan,
          row.netto,
          row.id_pmetod,
          row.kasir,
          row.id_sunfish_kasir,
          row.create_date,
          row.qty,
          row.id_voucher_menu,
          row.data_transaksi,
          row.bayar,
          row.no_kartu,
          row.potongan_invoice,
          row.kode_voucher,
          row.pos_mode,
          row.id_pengajuan,
          row.is_void,
          row.token,
          row.synced,
          row.void_synced,
          row.token_gwp
        );
      });

      const query = `
        INSERT INTO public.cart_header_backup (
          id_penjualan, kode_toko, id_customer, bruto, potongan, netto,
          id_pmetod, kasir, id_sunfish_kasir, create_date, qty,
          id_voucher_menu, data_transaksi, bayar, no_kartu,
          potongan_invoice, kode_voucher, pos_mode, id_pengajuan,
          is_void, "token", synced, void_synced, token_gwp
        )
        VALUES ${values.join(',')}
        ON CONFLICT (id_penjualan,kode_toko) DO NOTHING
      `;

      await pgClient.query(query, params);
    }

  } catch (err) {
    console.error('❌ FATAL ERROR:', err);
  }
}

migrate();