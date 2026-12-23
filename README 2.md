# Producer Service

Spring Boot REST service that publishes `CustomerEvent` messages to the Kafka topic `customer-topic`.

This project **only publishes events**. The events are processed by a separate project:
[ConsumerService](https://github.com/Ashvanee-Patel/ConsumerService).

This repository also contains the Docker Compose file that runs Kafka and Kafka UI for both services.

## Table of contents

- [Tech stack](#tech-stack)
- [Architecture](#architecture)
- [What happens before the first request](#what-happens-before-the-first-request)
- [What happens on each request](#what-happens-on-each-request)
- [Project structure](#project-structure)
- [Configuration](#configuration)
- [Getting started](#getting-started)
- [Testing](#testing)
- [Troubleshooting](#troubleshooting)
- [Related projects](#related-projects)

## Tech stack

| Area | Technology |
|---|---|
| Language | Java 25 |
| Framework | Spring Boot 4.2.0, Spring for Apache Kafka 4.2.0 |
| Messaging | Apache Kafka (KRaft mode) and Kafka UI, run with Docker Compose |
| Build | Gradle |
| Other | Lombok |

## Architecture

Kafka and Kafka UI run in Docker. ProducerService and ConsumerService run on your machine (for example from IntelliJ) and connect to Kafka on `localhost:29092`.

```mermaid
flowchart LR
    client["Client<br/>Postman / curl"]
 
    subgraph host["Your machine"]
        producer["ProducerService<br/>Spring Boot, port 8080<br/>(this repository)"]
        consumer["ConsumerService<br/>Spring Boot, no web port<br/>(separate repository)"]
        browser["Browser"]
    end
 
    subgraph docker["Docker network: kafka-net (started from this repository)"]
        kafka["Kafka broker<br/>topic: customer-topic"]
        ui["Kafka UI<br/>host port 7575"]
    end
 
    client -->|"POST /customers/send"| producer
    producer -->|"publish<br/>localhost:29092"| kafka
    kafka -->|"deliver<br/>localhost:29092"| consumer
    ui -->|"kafka:9092"| kafka
    browser -->|"localhost:7575"| ui
 
    style consumer stroke-dasharray: 5 5
```

The dashed box is the separate [ConsumerService](https://github.com/Ashvanee-Patel/ConsumerService) project. This project never calls it directly. Kafka sits between the two.

The runtime flow below shows which method runs when you send one event.

```mermaid
sequenceDiagram
    participant C as Client (Postman)
    participant CC as CustomerController
    participant CP as CustomerProducer
    participant KT as KafkaTemplate
    participant K as Kafka (customer-topic)
    participant CO as ConsumerService
 
    C->>CC: POST /customers/send (JSON)
    CC->>CP: send(CustomerEvent)
    CP->>KT: send("customer-topic", key, event)
    KT->>K: serialize to JSON and append
    CC-->>C: 200 "Message Published"
    K-->>KT: acknowledgement
    KT-->>CP: callback logs "Message sent"
    Note over K,CO: Separate repository
    K->>CO: event delivered to consumer-service-group
```

Steps 1 to 5 run in this project. Steps 6 and 7 (`CustomerConsumer.consume()` and the notification logic) run in [ConsumerService](https://github.com/Ashvanee-Patel/ConsumerService).

### Ports

| Component | Port | Notes |
|---|---|---|
| ProducerService | 8080 | REST API |
| Kafka (from your machine) | 29092 | Advertised as `localhost:29092` |
| Kafka (inside Docker) | 9092 | Advertised as `kafka:9092`, used by Kafka UI |
| Kafka UI | 7575 | Mapped to port 8080 inside the container |

## What happens before the first request

1. `docker compose up -d` starts the `kafka` and `kafka-ui` containers on the `kafka-net` network.
2. Kafka reads its listener settings. Port 29092 is advertised as `localhost:29092` for your machine, and port 9092 is advertised as `kafka:9092` for other containers.
3. You run `ProducerServiceApplication` in IntelliJ. Spring Boot reads `application.yml` and builds the `KafkaTemplate` (producer) from it.
4. The `customerTopic()` bean in the main class creates `customer-topic` on the broker if it does not exist yet.

## What happens on each request

| Step | Where | What happens |
|---|---|---|
| 1 | Client | Sends `POST /customers/send` with a JSON body. |
| 2 | `CustomerController.sendMessage()` | Spring converts the JSON into a `CustomerEvent`, then calls the producer. |
| 3 | `CustomerProducer.send()` | Chooses the topic `customer-topic` and uses `customerId` as the message key. |
| 4 | `kafkaTemplate.send()` | The key goes through `StringSerializer`, the value through `JsonSerializer`. The message is sent to `localhost:29092`. |
| 5 | Kafka broker | Appends the message to `customer-topic`. The callback logs `Message sent: ...` and the API returns `Message Published`. |
| 6 to 7 | ConsumerService | Receives the event and runs the notification logic. See the ConsumerService repository. |

The HTTP call returns as soon as the message is handed to Kafka, so a slow consumer never slows down this API.

## Project structure

```text
ProducerService/
├── docker/
│   └── docker-compose.yml
├── src/main/java/Notification/NotificationService/
│   ├── controller/CustomerController.java
│   ├── dto/CustomerEvent.java
│   ├── CustomerProducer.java
│   └── ProducerServiceApplication.java      (also defines the NewTopic bean)
└── src/main/resources/application.yml
```

The event class:

```java
@Data
@NoArgsConstructor
@AllArgsConstructor
public class CustomerEvent {
    private Long customerId;
    private String customerName;
    private String action;      // CREATE, UPDATE, DELETE
}
```

## Configuration

### application.yml

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:29092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
```

### Topic creation

```java
@Bean
public NewTopic customerTopic() {
    return TopicBuilder.name("customer-topic")
            .partitions(1)
            .replicas(1)
            .build();
}
```

### Docker Compose (`docker/docker-compose.yml`)

```yaml
services:
  kafka:
    image: apache/kafka:latest
    container_name: kafka
    ports:
      - "29092:29092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,PLAINTEXT_HOST://:29092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
    volumes:
      - kafka-data:/var/lib/kafka/data
    networks:
      - kafka-net
 
  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      - kafka
    ports:
      - "7575:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local-kafka
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
      DYNAMIC_CONFIG_ENABLED: 'true'
    networks:
      - kafka-net
 
networks:
  kafka-net:
 
volumes:
  kafka-data:
```

The single-broker replication settings are required. Without them Kafka expects three brokers for its internal topics.

## Getting started

### Prerequisites

- JDK 25 (or the version this project uses)
- Docker Desktop, running
- IntelliJ IDEA or any Gradle-capable IDE

### 1. Start Kafka and Kafka UI

```bash
cd docker
docker compose up -d
```

Wait about 20 to 30 seconds, then open Kafka UI at <http://localhost:7575>. You should see 1 online cluster and 1 broker.

### 2. Start ConsumerService (optional, to see events processed)

Clone and run [ConsumerService](https://github.com/Ashvanee-Patel/ConsumerService). Start it before this project so it is already listening when the first event arrives.

### 3. Start ProducerService

Run `ProducerServiceApplication`. It listens on <http://localhost:8080>.

## Testing

**Postman:** `POST http://localhost:8080/customers/send`, body type `raw`, format `JSON`:

```json
{
  "customerId": 101,
  "customerName": "Ashvanee",
  "action": "CREATE"
}
```

**PowerShell:**

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8080/customers/send `
  -ContentType "application/json" `
  -Body '{"customerId":101,"customerName":"Ashvanee","action":"CREATE"}'
```

### Expected result

The API responds with `200 OK` and the body `Message Published`.

ProducerService console:

```text
Message sent: CustomerEvent(customerId=101, customerName=Ashvanee, action=CREATE)
```

The `Received event: ...` log appears in the **ConsumerService** console, not here. You can also open **Topics → customer-topic → Messages** in Kafka UI to see the stored event.

## Troubleshooting

| Problem | Cause and fix |
|---|---|
| Kafka UI shows 0 online clusters | Check `docker logs kafka`. Usually a wrong `KAFKA_ADVERTISED_LISTENERS` value. It must be `PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092`. |
| Connection warnings when ProducerService starts | Docker or Kafka is not running yet, or the app uses port `9092` instead of `29092`. |
| Send fails with a timeout | Check that the container is up with `docker ps` and that `bootstrap-servers` is `localhost:29092`. |
| Console flooded with `NOT_COORDINATOR` and `JoinGroup failed` | Kafka's internal state is stale from an earlier broken config. Run `docker compose down -v`, then `docker compose up -d`. This deletes all topics and messages. |
| `docker compose down` hangs | Docker Desktop is unresponsive. Press `Ctrl+C`, run `docker rm -f kafka kafka-ui`, or restart Docker Desktop. |
| `version is obsolete` warning | Harmless. Remove the `version:` line from `docker-compose.yml`. |
| Red `log` or getters in IntelliJ | Lombok is missing. Add `compileOnly` and `annotationProcessor` for Lombok in `build.gradle`, enable annotation processing, and reload Gradle. |

Consumer-side problems (deserialization errors, Jackson errors, group ID questions) are covered in the ConsumerService README.

## Related projects

| Project | Role |
|---|---|
| ProducerService (this repository) | REST API, publishes events, runs Kafka and Kafka UI through Docker Compose |
| [ConsumerService](https://github.com/Ashvanee-Patel/ConsumerService) | Listens to `customer-topic` and runs the notification logic |
 