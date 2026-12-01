// Consumer de pago 2 — INVENTARIO (grupo de Kafka propio: pagos-inventario).
// Parte del pago que procesa: descuenta del stock (tabla cards) las unidades compradas y deja
// stock_status en DESCONTADO o SIN_STOCK. Si no hay stock y el cobro ya estaba aprobado, marca el
// pago como REEMBOLSADO (compensación). Escucha el tópico "compras" y solo atiende "compra.creada".
const { runConsumer } = require("./kafka");
const { inTransaction } = require("./db");
const { EVENT_COMPRA_CREADA, lockOrder, saveOrder, resultado } = require("./estado");

const GROUP_ID = process.env.KAFKA_GROUP_ID || "pagos-inventario";
const DEMORA_MS = Number(process.env.PROCESSING_DELAY_MS || 1000);

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function procesar(orderId) {
  return inTransaction(async (client) => {
    const order = await lockOrder(client, orderId);
    if (!order) return { skip: "no existe" };
    // Idempotencia: un mensaje repetido no vuelve a descontar stock.
    if (order.stock_status !== "PENDIENTE") return { skip: `stock ya ${order.stock_status}` };

    let pago = order.payment_status;
    let stock;
    let faltante = null;

    if (pago === "RECHAZADO") {
      stock = "NO_APLICA"; // el cobro ya falló: no se toca el inventario
    } else {
      const { rows: items } = await client.query(
        "SELECT card_id, card_name, quantity FROM order_items WHERE order_id = $1 ORDER BY card_id",
        [orderId],
      );
      // Todo o nada: si una carta no alcanza, se deshacen los descuentos ya hechos de esta compra.
      await client.query("SAVEPOINT descuento");
      for (const item of items) {
        const res = await client.query(
          "UPDATE cards SET stock = stock - $2 WHERE id = $1 AND stock >= $2",
          [item.card_id, item.quantity],
        );
        if (res.rowCount === 0) {
          faltante = item.card_name || item.card_id;
          break;
        }
      }
      if (faltante) {
        await client.query("ROLLBACK TO SAVEPOINT descuento");
        stock = "SIN_STOCK";
        if (pago === "APROBADO") pago = "REEMBOLSADO"; // el cobro llegó antes: se reembolsa
      } else {
        stock = "DESCONTADO";
      }
    }
    const status = await saveOrder(client, orderId, pago, stock);
    return { pago, stock, status, faltante };
  });
}

function start() {
  return runConsumer({
    name: "consumer-pago-inventario",
    groupId: GROUP_ID,
    producer: true,
    handle: async (event, meta, publish) => {
      if (event.type !== EVENT_COMPRA_CREADA) return;
      const orderId = event.body?.orderId;
      if (!orderId) return console.warn("⚠️ [inventario] evento sin orderId, se omite");

      await sleep(DEMORA_MS);
      const r = await procesar(orderId);
      if (r.skip) return console.log(`↩️ [inventario] compra ${orderId}: ${r.skip}`);

      console.log(`📦 [inventario] compra ${orderId} | stock ${r.stock}${r.faltante ? ` (falta: ${r.faltante})` : ""} | estado ${r.status} | p${meta.partition} o${meta.offset}`);
      await publish(
        resultado("compra.stock-procesado", orderId, { paymentStatus: r.pago, stockStatus: r.stock, status: r.status, faltante: r.faltante }),
        orderId,
      );
    },
  });
}

module.exports = { procesar };

// Solo arranca el consumer cuando se ejecuta directamente (node src/pago-inventario.js), no al importarlo en pruebas.
if (require.main === module) {
  start().catch((err) => {
    console.error("❌ [inventario] error fatal:", err.message);
    process.exit(1); // Docker lo reinicia (restart: unless-stopped)
  });
}
