// Conexión a Supabase (PostgreSQL) para los consumers de pago. Igual que en las Lambdas:
// la cadena llega por variable de entorno (DATABASE_URL) y nunca está en el código.
const { Pool } = require("pg");

if (!process.env.DATABASE_URL) {
  console.error("Falta la variable DATABASE_URL (cadena del session pooler de Supabase)");
  process.exit(1);
}

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  // Supabase exige SSL; en local (Postgres sin SSL) se apaga con DATABASE_SSL=false.
  ssl: process.env.DATABASE_SSL === "false" ? false : { rejectUnauthorized: false },
  max: 2,
  connectionTimeoutMillis: 5000,
});

/** Ejecuta fn(client) dentro de una transacción: COMMIT si todo sale bien, ROLLBACK si falla. */
async function inTransaction(fn) {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const result = await fn(client);
    await client.query("COMMIT");
    return result;
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

module.exports = { pool, inTransaction };
