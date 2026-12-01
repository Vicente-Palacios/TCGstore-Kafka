// Consumer de LOGS (grupo de Kafka propio: logs).
// Escucha TODOS los eventos del tópico "compras" (compra creada, pago procesado, stock procesado)
// y envía cada uno a la Lambda "purchase-logger", que lo guarda en DynamoDB.
// Credenciales de AWS: no hay claves en el código ni en el contenedor; el SDK las toma del rol de la
// instancia EC2 (LabInstanceProfile) a través del servicio de metadatos.
const { LambdaClient, InvokeCommand } = require("@aws-sdk/client-lambda");
const { runConsumer } = require("./kafka");

const GROUP_ID = process.env.KAFKA_GROUP_ID || "logs";
const FUNCTION_NAME = process.env.LOG_LAMBDA_NAME || "purchase-logger";

const lambda = new LambdaClient({ region: process.env.AWS_REGION || "us-east-1" });

runConsumer({
  name: "consumer-logs",
  groupId: GROUP_ID,
  handle: async (event, meta) => {
    const payload = { event, kafka: meta };
    // RequestResponse: se espera la respuesta para saber si la Lambda guardó el log.
    // Si falla, se lanza el error y Kafka vuelve a entregar el mensaje (la Lambda ignora duplicados).
    const res = await lambda.send(
      new InvokeCommand({
        FunctionName: FUNCTION_NAME,
        InvocationType: "RequestResponse",
        Payload: Buffer.from(JSON.stringify(payload)),
      }),
    );
    const body = res.Payload ? Buffer.from(res.Payload).toString() : "";
    if (res.FunctionError) {
      throw new Error(`Lambda ${FUNCTION_NAME} devolvió error: ${body}`);
    }
    console.log(`📝 [logs] ${event.type} | compra ${event.body?.orderId ?? "-"} | p${meta.partition} o${meta.offset} -> ${body}`);
  },
}).catch((err) => {
  console.error("❌ [logs] error fatal:", err.message);
  process.exit(1);
});
