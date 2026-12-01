# TCG Store — Kafka y consumers (Evaluación 3)

Apache Kafka (modo KRaft), Kafka UI y los **3 consumers Node.js** que procesan las compras de TCG Store. Todo corre con Docker Compose en la **misma EC2** que la API (BFF) y se despliega con **GitHub Actions**.

La documentación completa del sistema (contexto, RF, RNF, historias de usuario, flujos y C4 nivel 2) está en el repositorio de la API: **TCGstore-BFF / docs**.

## Qué hay aquí

| Servicio (docker-compose) | Imagen | Grupo de Kafka | Qué hace |
|---|---|---|---|
| `kafka` | apache/kafka:3.7.0 | — | Broker KRaft (sin ZooKeeper), como la guía del curso. Escucha en `kafka:9092` solo dentro de la red Docker. |
| `kafka-init` | apache/kafka:3.7.0 | — | Crea el tópico `compras` (2 particiones) y termina. |
| `kafka-ui` | provectuslabs/kafka-ui:v0.7.2 | — | Consola web: tópicos, mensajes, grupos y lag. Solo en `127.0.0.1:8080` de la EC2. |
| `consumer-pago-cobro` | este repo | `pagos-cobro` | **Parte 1 del pago:** autoriza el cobro (simulado) y actualiza `orders.payment_status`. |
| `consumer-pago-inventario` | este repo | `pagos-inventario` | **Parte 2 del pago:** descuenta el stock de `cards` y actualiza `orders.stock_status`. |
| `consumer-logs` | este repo | `logs` | Envía cada evento a la Lambda `purchase-logger`, que lo guarda en DynamoDB. |

Como cada consumer tiene **su propio grupo**, Kafka le entrega a cada uno una copia de cada mensaje del tópico. Dentro de un grupo, las 2 particiones se reparten entre las instancias de ese grupo (igual que en la guía: `node consumer.js Instancia-1` / `Instancia-2`).

## C3 — Componentes

```mermaid
flowchart TD
    BFF[API Spring Boot<br/>produce compra.creada] -->|kafka:9092| T[[Tópico compras<br/>2 particiones · key = id compra]]
    UI[Kafka UI] -. administra .-> T

    T -->|grupo pagos-cobro| C1
    T -->|grupo pagos-inventario| C2
    T -->|grupo logs| C3

    subgraph CONS[Consumers · un contenedor cada uno · misma imagen]
        C1[pago-cobro.js<br/>parte 1: cobro]
        C2[pago-inventario.js<br/>parte 2: inventario]
        C3[logs.js]
    end

    subgraph SHARED[Módulos compartidos]
        K[kafka.js<br/>conexión, grupo, parseo,<br/>publica eventos de resultado]
        E[estado.js<br/>reglas de estado, FOR UPDATE,<br/>compensación]
        DB[db.js<br/>pool pg + transacciones]
    end

    C1 & C2 --> E --> DB
    CONS -. usan .-> K
    DB -->|pg · TLS| SB[(Supabase<br/>orders · order_items · cards)]
    C3 -->|AWS SDK Invoke| L[Lambda purchase-logger] -->|PutItem| DY[(DynamoDB<br/>tcgstore-event-logs)]
```

| Archivo | Capa | Responsabilidad |
|---|---|---|
| `src/kafka.js` | Infraestructura (cliente Kafka) | Conecta con reintentos, se suscribe con el `groupId` recibido, parsea JSON (los mensajes inválidos se omiten), publica en el mismo tópico los eventos de resultado (`compra.pago-procesado`, `compra.stock-procesado`) y se desconecta ordenadamente con SIGTERM. |
| `src/db.js` | Infraestructura (cliente BD) | Pool de PostgreSQL con TLS y helper `inTransaction` (COMMIT / ROLLBACK). |
| `src/estado.js` | Dominio | Estados de la compra, bloqueo de la fila (`SELECT … FOR UPDATE`), cálculo del estado general y compensación de stock. |
| `src/pago-cobro.js` | Consumer | Regla de cobro: aprueba hasta `PAYMENT_LIMIT` (USD 10.000); si el stock ya se descontó y el cobro se rechaza, devuelve el stock; si ya no había stock, anula el cobro. |
| `src/pago-inventario.js` | Consumer | Descuenta todas las cartas o ninguna (savepoint); si falta stock y el cobro ya estaba aprobado, lo marca REEMBOLSADO. |
| `src/logs.js` | Consumer | Invoca la Lambda con `RequestResponse`; si falla, Kafka reentrega el mensaje. |

### Garantías

- **Idempotencia:** cada consumer solo actúa si su parte sigue en `PENDIENTE`; un mensaje repetido no vuelve a cobrar ni a descontar. La Lambda de logs ignora `eventId` repetidos.
- **Concurrencia:** los dos consumers de pago pueden llegar en cualquier orden o al mismo tiempo. Bloquean la fila de la compra, así que nunca se pisan.
- **Stock nunca negativo:** `UPDATE cards SET stock = stock - n WHERE id = ? AND stock >= n`.
- **Reintentos:** si un handler lanza un error, kafkajs no confirma el offset y vuelve a entregar el mensaje.

### Estados

| `payment_status` (cobro) | `stock_status` (inventario) | `status` |
|---|---|---|
| APROBADO | DESCONTADO | COMPLETADA |
| RECHAZADO / ANULADO / REEMBOLSADO | cualquiera | RECHAZADA |
| cualquiera | SIN_STOCK / NO_APLICA / DEVUELTO | RECHAZADA |
| alguno PENDIENTE | | PENDIENTE |

## Despliegue (CI/CD)

Cada push a `main` (o **Actions → Run workflow**) ejecuta [`.github/workflows/deploy.yml`](.github/workflows/deploy.yml):

1. `npm ci` y revisión de sintaxis de los consumers.
2. Construye la imagen `ghcr.io/vicente-palacios/tcgstore-consumers` y la sube a GHCR.
3. Copia `docker-compose.yml` a la EC2 (`/home/ec2-user/tcgstore-kafka`).
4. Por SSH: instala el plugin `docker compose` si falta, escribe `.env` con `DATABASE_URL` (permisos 600), crea la red `tcgstore-net` si no existe, y ejecuta `docker compose pull` + `up -d`.

Configuración del repositorio (**Settings → Secrets and variables → Actions**):

| Tipo | Nombre | Valor |
|---|---|---|
| Variable | `TARGET_HOST_IP` | IP elástica de la EC2 (la misma del repo de la API) |
| Secret | `EC2_SSH_KEY` | Contenido del `.pem` de la EC2 (el mismo del repo de la API) |
| Secret | `GH_CR_PAT` | Token de GitHub con `read:packages` (el mismo del repo de la API) |
| Secret | `SUPABASE_DATABASE_URL` | Cadena del **session pooler** de Supabase: `postgresql://postgres.<ref>:<password>@aws-0-us-east-1.pooler.supabase.com:5432/postgres` (la misma `DATABASE_URL` de las Lambdas) |

El consumer de logs no necesita claves de AWS: usa el rol de la instancia (`LabInstanceProfile`).

## Operación en la EC2

```bash
cd ~/tcgstore-kafka
sudo docker compose ps                          # estado de los 6 servicios
sudo docker compose logs -f consumer-pago-cobro # logs en vivo (Ctrl+C para salir)
sudo docker logs kafka-init                     # descripción del tópico "compras"
sudo docker stats --no-stream                   # memoria de cada contenedor
```

### Abrir Kafka UI (túnel SSH, sin abrir puertos)

En tu PC (PowerShell), con la llave de la EC2:

```powershell
ssh -i C:\ruta\a\tu-llave.pem -L 8080:localhost:8080 ec2-user@<IP-ELASTICA>
```

Deja esa ventana abierta y entra a **http://localhost:8080** → cluster `tcgstore` → Topics → `compras` → Messages / Consumers.

## Pruebas

`test/pagos.test.js` prueba la lógica de los dos consumers de pago (caso feliz, sin stock, rechazos con compensación, concurrencia e idempotencia) contra un **PostgreSQL local** (se niega a correr contra Supabase):

```bash
DATABASE_URL=postgresql://postgres@localhost:5432/tcgtest DATABASE_SSL=false npm test
```

## Variables de los consumers

| Variable | Por defecto | Uso |
|---|---|---|
| `KAFKA_BROKERS` | `kafka:9092` | Broker |
| `KAFKA_TOPIC` | `compras` | Tópico |
| `KAFKA_GROUP_ID` | `pagos-cobro` / `pagos-inventario` / `logs` | Grupo de cada consumer |
| `DATABASE_URL` | — | Supabase (solo consumers de pago; viene de `.env`) |
| `PAYMENT_LIMIT` | `10000` | Monto máximo que aprueba el cobro simulado |
| `PROCESSING_DELAY_MS` | 2000 cobro / 1000 inventario | Pausa que imita una pasarela real |
| `LOG_LAMBDA_NAME` | `purchase-logger` | Lambda que guarda los logs |
| `AWS_REGION` | `us-east-1` | Región del SDK |
