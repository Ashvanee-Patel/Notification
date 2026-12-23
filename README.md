# Producer Service



--------------------------------------------
# Kafka and Kafka UI run in Docker, and the Spring Boot app runs on your machine from IntelliJ. This first drawing shows how they connect
![img.png](image/SystemFlow.png)

Next is the step-by-step runtime flow, showing which method runs when you send one event.

![img.png](image/Applicationflow.png)

## What happens before the first request

1. docker compose up -d starts the kafka and kafka-ui containers on the kafka-net network.

2. Kafka reads its listener settings. Port 29092 is advertised as localhost:29092 for your machine, and port 9092 is advertised as kafka:9092 for other containers.

3. You run NotificationServiceApplication in IntelliJ. Spring Boot reads application.yml and builds the KafkaTemplate (producer) from it.

4. The customerTopic() bean in your main class creates customer-topic on the broker.

5. @KafkaListener on CustomerConsumer starts a consumer with group-id: customer-group. It joins the group, gets partition customer-topic-0, and waits. This is the "partitions assigned" line you saw in the log.

## What happens on each request

![img.png](image/Stepsdescription.png)

-----------------------------------------------------------------
# this project only publishes events, and  now the ConsumerService repo.
https://github.com/Ashvanee-Patel/ConsumerService
