// Consumer de pago 1 — COBRO (grupo de Kafka propio: pagos-cobro).
// Parte del pago que procesa: autoriza (simulado) el cobro de la compra y deja payment_status
// en APROBADO o RECHAZADO (o ANULADO si el inventario ya la rechazó por falta de stock). Si el pago se rechaza y el inventario ya había descontado stock,
// lo devuelve (compensación). Escucha el tópico "compras" y solo atiende "compra.creada".
const { runConsumer } = require("./kafka");
const { inTransaction } = require("./db");
const { EVENT_COMPRA_CREADA, lockOrder, saveOrder, devolverStock, resultado } = require("./estado");

const GROUP_ID = process.env.KAFKA_GROUP_ID || "pagos-cobro";
// Regla de la pasarela simulada: se rechazan los cobros sobre este monto (USD).
const LIMITE_COBRO = Number(process.env.PAYMENT_LIMIT || 10000);
// Pausa que imita la latencia de una pasarela de pago real (se ve el estado PENDIENTE en la UI).
const DEMORA_MS = Number(process.env.PROCESSING_DELAY_MS || 2000);

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function procesar(orderId) {
  return inTransaction(async (client) => {
    const order = await lockOrder(client, orderId);
    if (!order) return { skip: "no existe" };
    // Idempotencia: si Kafka entrega el mismo mensaje otra vez, la compra ya no está PENDIENTE.
    if (order.payment_status !== "PENDIENTE") return { skip: `pago ya ${order.payment_status}` };

    const total = Number(order.total);
    let stock = order.stock_status;
    let pago;
    if (stock === "SIN_STOCK") {
      pago = "ANULADO"; // el inventario ya rechazó la compra: no se cobra
    } else {
      pago = total <= LIMITE_COBRO ? "APROBADO" : "RECHAZADO";
    }

    if (pago === "RECHAZADO" && stock === "DESCONTADO") {
      await devolverStock(client, orderId); // el inventario llegó antes: se devuelven las unidades
      stock = "DEVUELTO";
    }
    const status = await saveOrder(client, orderId, pago, stock);
    return { pago, stock, status, total };
  });
}

function start() {
  return runConsumer({
    name: "consumer-pago-cobro",
    groupId: GROUP_ID,
    producer: true,
    handle: async (event, meta, publish) => {
      if (event.type !== EVENT_COMPRA_CREADA) return; // los eventos de resultado no son para este consumer
      const orderId = event.body?.orderId;
      if (!orderId) return console.warn("⚠️ [cobro] evento sin orderId, se omite");

      await sleep(DEMORA_MS);
      const r = await procesar(orderId);
      if (r.skip) return console.log(`↩️ [cobro] compra ${orderId}: ${r.skip}`);

      console.log(`💳 [cobro] compra ${orderId} | total ${r.total} | pago ${r.pago} | estado ${r.status} | p${meta.partition} o${meta.offset}`);
      await publish(
        resultado("compra.pago-procesado", orderId, { paymentStatus: r.pago, stockStatus: r.stock, status: r.status, total: r.total }),
        orderId,
      );
    },
  });
}

module.exports = { procesar };

// Solo arranca el consumer cuando se ejecuta directamente (node src/pago-cobro.js), no al importarlo en pruebas.
if (require.main === module) {
  start().catch((err) => {
    console.error("❌ [cobro] error fatal:", err.message);
    process.exit(1); // Docker lo reinicia (restart: unless-stopped)
  });
}
