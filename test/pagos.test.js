// Prueba de la lógica de los consumers de pago contra un PostgreSQL LOCAL (nunca contra Supabase: crea y borra datos).
// Uso: DATABASE_URL=postgresql://postgres@localhost:5432/tcgtest DATABASE_SSL=false node test/pagos.test.js
// Requiere las tablas cards (id, name, price, stock) y las de sql/orders.sql del repo del BFF.
const assert = require("node:assert");
if (/supabase/i.test(process.env.DATABASE_URL || "") || process.env.DATABASE_SSL !== "false") {
  console.error("Esta prueba borra datos: úsala solo con un PostgreSQL local (DATABASE_SSL=false).");
  process.exit(1);
}
const path = require("node:path").join(__dirname, "..");
const { pool } = require(path + "/src/db");
const cobro = require(path + "/src/pago-cobro");
const inv = require(path + "/src/pago-inventario");

async function q(sql, p) { return (await pool.query(sql, p)).rows; }
async function order(id, total, items) {
  await q("INSERT INTO orders (id,buyer,buyer_id,total,status,payment_status,stock_status,created_at,updated_at) VALUES ($1,'a@b.cl','sub',$2,'PENDIENTE','PENDIENTE','PENDIENTE',now(),now())", [id, total]);
  for (const [i, [card, qty]] of items.entries()) await q("INSERT INTO order_items VALUES ($1,$2,$3,$3,$4,10)", [id + i, id, card, qty]);
}
const st = async (id) => (await q("SELECT status,payment_status p,stock_status s FROM orders WHERE id=$1", [id]))[0];
const stock = async (id) => (await q("SELECT stock FROM cards WHERE id=$1", [id]))[0].stock;

(async () => {
  await q("DELETE FROM order_items; DELETE FROM orders; DELETE FROM cards WHERE id IN ('c1','c2')");
  await q("INSERT INTO cards (id,name,price,stock) VALUES ('c1','Charizard',10,5),('c2','Lotus',20,1)");
  // 1) caso feliz: cobro y luego inventario
  await order("o1", 30, [["c1", 2]]);
  await cobro.procesar("o1"); assert.deepEqual(await st("o1"), { status: "PENDIENTE", p: "APROBADO", s: "PENDIENTE" });
  await inv.procesar("o1"); assert.deepEqual(await st("o1"), { status: "COMPLETADA", p: "APROBADO", s: "DESCONTADO" });
  assert.equal(await stock("c1"), 3);
  // idempotencia: repetir no cambia nada
  assert.ok((await inv.procesar("o1")).skip); assert.ok((await cobro.procesar("o1")).skip); assert.equal(await stock("c1"), 3);
  // 2) sin stock (todo o nada): c1 alcanza, c2 no -> no se descuenta nada; cobro aprobado se reembolsa
  await order("o2", 50, [["c1", 1], ["c2", 2]]);
  await cobro.procesar("o2");
  await inv.procesar("o2"); assert.deepEqual(await st("o2"), { status: "RECHAZADA", p: "REEMBOLSADO", s: "SIN_STOCK" });
  assert.equal(await stock("c1"), 3); assert.equal(await stock("c2"), 1);
  // 3) pago rechazado después de descontar -> se devuelve el stock
  await order("o3", 20000, [["c1", 1]]);
  await inv.procesar("o3"); assert.equal(await stock("c1"), 2);
  await cobro.procesar("o3"); assert.deepEqual(await st("o3"), { status: "RECHAZADA", p: "RECHAZADO", s: "DEVUELTO" });
  assert.equal(await stock("c1"), 3);
  // 4) pago rechazado antes -> inventario no toca stock
  await order("o4", 20000, [["c1", 1]]);
  await cobro.procesar("o4"); await inv.procesar("o4");
  assert.deepEqual(await st("o4"), { status: "RECHAZADA", p: "RECHAZADO", s: "NO_APLICA" }); assert.equal(await stock("c1"), 3);
  // 5) concurrencia: ambos a la vez sobre la misma compra
  await order("o5", 10, [["c1", 1]]);
  await Promise.all([cobro.procesar("o5"), inv.procesar("o5")]);
  assert.deepEqual(await st("o5"), { status: "COMPLETADA", p: "APROBADO", s: "DESCONTADO" }); assert.equal(await stock("c1"), 2);
  // 6) sin stock antes que el cobro -> el cobro se anula (no se cobra)
  await order("o6", 20, [["c2", 5]]);
  await inv.procesar("o6"); await cobro.procesar("o6");
  assert.deepEqual(await st("o6"), { status: "RECHAZADA", p: "ANULADO", s: "SIN_STOCK" }); assert.equal(await stock("c2"), 1);
  // 7) compra inexistente
  assert.ok((await cobro.procesar("nope")).skip);
  console.log("TODAS LAS PRUEBAS OK");
  await pool.end();
})().catch(async (e) => { console.error(e); process.exit(1); });
