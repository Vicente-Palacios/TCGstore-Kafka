// Conexión a Kafka compartida por los 3 consumers (mismo patrón que consumer.js de la guía del curso).
// Cada consumer llama a runConsumer() con SU PROPIO groupId: así Kafka le entrega a cada grupo
// una copia de cada mensaje del tópico (los grupos no compiten entre sí).
const { Kafka, logLevel } = require("kafkajs");

const BROKERS = (process.env.KAFKA_BROKERS || "kafka:9092").split(",");
const TOPIC = process.env.KAFKA_TOPIC || "compras";

function createKafka(clientId) {
  return new Kafka({
    clientId,
    brokers: BROKERS,
    logLevel: logLevel.WARN,
    // Al arrancar junto con Kafka el broker puede tardar unos segundos: se reintenta la conexión.
    retry: { initialRetryTime: 1000, retries: 10 },
  });
}

// Lee el valor del mensaje como JSON. Si no es JSON válido devuelve null (mensaje "veneno":
// se registra y se salta, para no bloquear la partición reintentándolo para siempre).
function parseEvent(message) {
  try {
    return JSON.parse(message.value.toString());
  } catch {
    return null;
  }
}

/**
 * Levanta un consumer del tópico de compras.
 * handle(event, meta) se ejecuta por cada mensaje; si lanza un error, kafkajs NO confirma el offset
 * y vuelve a entregar el mensaje (reintento). Por eso cada handler es idempotente.
 */
async function runConsumer({ name, groupId, handle, producer = false }) {
  const kafka = createKafka(name);
  const consumer = kafka.consumer({ groupId });
  const prod = producer ? kafka.producer() : null;

  await consumer.connect();
  if (prod) await prod.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: false });
  console.log(`📥 [${name}] conectado | tópico=${TOPIC} | grupo=${groupId}`);

  // Publica un evento de resultado en el mismo tópico (lo registra el consumer de logs).
  const publish = async (event, key) => {
    if (!prod) return;
    await prod.send({ topic: TOPIC, messages: [{ key, value: JSON.stringify(event) }] });
  };

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const meta = {
        topic,
        partition,
        offset: message.offset,
        key: message.key ? message.key.toString() : null,
        timestamp: message.timestamp,
      };
      const event = parseEvent(message);
      if (!event) {
        console.warn(`⚠️ [${name}] mensaje no es JSON, se omite | partición ${partition} offset ${message.offset}`);
        return;
      }
      await handle(event, meta, publish);
    },
  });

  // Apagado ordenado (docker stop envía SIGTERM): se sale del grupo y se libera la conexión.
  const shutdown = async (signal) => {
    console.log(`🛑 [${name}] ${signal}: desconectando...`);
    try {
      await consumer.disconnect();
      if (prod) await prod.disconnect();
    } finally {
      process.exit(0);
    }
  };
  process.on("SIGTERM", () => shutdown("SIGTERM"));
  process.on("SIGINT", () => shutdown("SIGINT"));
}

module.exports = { runConsumer, TOPIC };
