# andesstay-ms-kafka-admin

Microservicio administrador de tópicos Kafka para AndesStay.

Spring Boot 3.4.3 / Java 21. API interna en el puerto 8086. En la EC2 este servicio no se publica: queda solo en backend-net y no tiene ruta en el API Gateway.

El `docker-compose.yml` de esta carpeta levanta un Kafka de un nodo con `apache/kafka:3.8.1` para esta máquina. No reemplaza el compose de `andesstay-infra`.

## Arranque local

```bash
docker compose up -d kafka
.\mvnw.cmd spring-boot:run
```

Health:

```bash
curl http://localhost:8086/api/health
```

Respuesta esperada cuando el broker local está arriba:

```json
{
  "status": "UP",
  "service": "andesstay-ms-kafka-admin",
  "kafka": "CONNECTED"
}
```

## API REST

El servicio no tiene autenticación propia ni ruta en el API Gateway. En la EC2 sigue solo en `backend-net` y no se publica.

| Método | Ruta | Descripción |
| --- | --- | --- |
| `GET` | `/api/health` | Estado del servicio y conexión al clúster |
| `POST` | `/api/topics` | Crear tópico |
| `GET` | `/api/topics` | Listar tópicos, sin los internos |
| `GET` | `/api/topics/{name}` | Describir un tópico: `partitions`, `replicationFactor`, `retentionMs` y `cleanupPolicy` |
| `DELETE` | `/api/topics/{name}` | Eliminar tópico |
| `GET` | `/api/consumer-groups/{groupId}` | Estado del grupo, cantidad de miembros y lag por partición |

`GET /api/topics/{name}` responde la misma forma que el `POST`. `reservations.events` y `reservations.activity` se pueden describir. Esos nombres siguen prohibidos solo en `POST` y `DELETE`.

El listado omite los tópicos internos. El `GET` por nombre no los rechaza: si existen, se describen, también `__consumer_offsets`. Un 404 significa que el tópico no existe.

`GET /api/consumer-groups/{groupId}` responde `groupId`, `state`, `members` (cantidad) y `assignments`. Cada assignment trae `topic`, `partition` y `lag`. El lag es el log-end offset menos el offset comprometido de esa partición. Si no hay offset comprometido, el lag es el log-end offset. Cada partición aparece una sola vez.

### Códigos HTTP

| Código | Cuándo |
| --- | --- |
| `201` | Tópico creado |
| `200` | Listado, descripción de tópico o de consumer group |
| `204` | Eliminación OK |
| `400` | Nombre inválido, vacío, `.` o `..`; dato inválido; nombre ya existente; o tópico reservado en `POST` y `DELETE`. Cuerpo `{"error":"..."}` |
| `404` | Tópico o consumer group que no existe. Cuerpo `{"error":"..."}` |
| `503` | Kafka caído, timeout o fallo de conexión del AdminClient. Cuerpo `{"error":"kafka is unavailable"}`, sin el mensaje del cliente |

`replicationFactor` acepta 1, 2 o 3. En esta máquina el broker de un nodo solo puede crear réplica 1.

### Ejemplo

```bash
curl -X POST http://localhost:8086/api/topics ^
  -H "Content-Type: application/json" ^
  -d "{\"name\":\"h04-demo\",\"partitions\":1,\"replicationFactor\":1,\"retentionMs\":86400000,\"cleanupPolicy\":\"delete\"}"
```

## Variables

| Variable | Default | Uso |
| --- | --- | --- |
| `SERVER_PORT` | `8086` | Puerto HTTP |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Bootstrap del AdminClient |
