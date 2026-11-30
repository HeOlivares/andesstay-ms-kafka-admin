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

| Método | Ruta | Descripción |
| --- | --- | --- |
| `GET` | `/api/health` | Estado del servicio y conexión al clúster |
| `POST` | `/api/topics` | Crear tópico |
| `GET` | `/api/topics` | Listar tópicos, sin los internos |
| `DELETE` | `/api/topics/{name}` | Eliminar tópico |

### Códigos HTTP

| Código | Cuándo |
| --- | --- |
| `201` | Tópico creado |
| `200` | Listado |
| `204` | Eliminación OK |
| `400` | Dato inválido, nombre ya existente, o tópico reservado `reservations.events` / `reservations.activity` |
| `404` | `DELETE` de un tópico que no existe, cuerpo `{"error":"..."}` |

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
