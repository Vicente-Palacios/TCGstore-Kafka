// Reglas compartidas por los dos consumers de pago.
//
// Una compra (tabla orders) tiene dos "partes" que se procesan en paralelo, cada una por su consumer:
//   payment_status (consumer pago-cobro):      PENDIENTE -> APROBADO | RECHAZADO | ANULADO | REEMBOLSADO
//   stock_status   (consumer pago-inventario): PENDIENTE -> DESCONTADO | SIN_STOCK | NO_APLICA | DEVUELTO
// El estado general (status) se calcula con ambas partes:
//   COMPLETADA = pago APROBADO y stock DESCONTADO
//   RECHAZADA  = alguna de las dos partes falló
//   PENDIENTE  = falta que termine alguna de las dos

const EVENT_COMPRA_CREADA = "compra.creada";

const FALLOS_PAGO = new Set(["RECHAZADO", "ANULADO", "REEMBOLSADO"]);
const FALLOS_STOCK = new Set(["SIN_STOCK", "NO_APLICA", "DEVUELTO"]);

function estadoGeneral(paymentStatus, stockStatus) {
  if (FALLOS_PAGO.has(paymentStatus) || FALLOS_STOCK.has(stockStatus)) return "RECHAZADA";
  if (paymentStatus === "APROBADO" && stockStatus === "DESCONTADO") return "COMPLETADA";
  return "PENDIENTE";
}

/** Bloquea la fila de la compra hasta el COMMIT: los dos consumers nunca la modifican a la vez. */
async function lockOrder(client, orderId) {
  const { rows } = await client.query(
    "SELECT id, total, payment_status, stock_status, status FROM orders WHERE id = $1 FOR UPDATE",
    [orderId],
  );
  return rows[0] ?? null;
}

async function saveOrder(client, orderId, paymentStatus, stockStatus) {
  const status = estadoGeneral(paymentStatus, stockStatus);
  await client.query(
    `UPDATE orders SET payment_status = $2, stock_status = $3, status = $4, updated_at = now()
     WHERE id = $1`,
    [orderId, paymentStatus, stockStatus, status],
  );
  return status;
}

/** Devuelve al inventario las unidades de la compra (compensación cuando el pago se rechaza después). */
async function devolverStock(client, orderId) {
  await client.query(
    `UPDATE cards c SET stock = c.stock + i.quantity
     FROM order_items i WHERE i.order_id = $1 AND c.id = i.card_id`,
    [orderId],
  );
}

/** Evento de resultado que se publica en el tópico (lo guarda en DynamoDB el consumer de logs). */
function resultado(type, orderId, extra) {
  return {
    type,
    eventId: require("node:crypto").randomUUID(),
    occurredAt: new Date().toISOString(),
    body: { orderId, ...extra },
  };
}

module.exports = { EVENT_COMPRA_CREADA, estadoGeneral, lockOrder, saveOrder, devolverStock, resultado };
