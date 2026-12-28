# FraudDetect: learn Kafka with Spring Boot

A small app that reads payments from Kafka, finds the suspicious ones, and remembers a count for every user.

## Run it

You need Java 21 or newer, and Docker Desktop.

1. Start ZooKeeper and Kafka:

   ```bash
   docker compose up -d
   ```

   Ports 2181 and 9092 must be free. If you already have the `fraud-kafka` and `fraud-zookeeper` containers running, skip this step and use those. In the commands below, replace `docker compose exec kafka` with `docker exec fraud-kafka`.

2. Start the app:

   ```bash
   ./mvnw spring-boot:run
   ```

3. Open Swagger: http://localhost:9191/swagger-ui.html

## Try it in Swagger

| Step | Endpoint | What happens |
|---|---|---|
| 1 | `POST /api/transactions/single` with `USER_7` and `500` | Stored in Kafka, no alert |
| 2 | The same, with `15000` | Fraud alert in the log |
| 3 | The same, with `12000` | A second alert |
| 4 | `GET /api/fraud/counts` | `USER_7` has 2 alerts |
| 5 | `GET /api/fraud/highest` | `USER_7` has 15000 |
| 6 | `POST /api/transactions` | Sends 50 random payments |
| 7 | `GET /api/fraud/topology` | Prints the path of a message |

After a restart, steps 4 and 5 can answer "The state store is loading" for about a minute.

## Look inside Kafka

```bash
docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

```bash
docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic fraud-alerts --from-beginning
```

## The classes

| Class | Job |
|---|---|
| `FraudDetectApplication` | Starts the app |
| `KafkaConfig` | Creates the two topics |
| `Transaction` | The message |
| `TransactionController` | Producer, sends 50 random payments |
| `SingleTransactionController` | Producer, sends one payment that you choose |
| `FraudDetectionStream` | Stateless stream (DSL): keeps amounts above 10,000 |
| `FraudStatsStream` | Stateful stream: counts alerts for every user |
| `HighestAmountProcessor` | Processor API: remembers the highest amount |
| `FraudAlertListener` | Simple consumer, stateless |
| `FraudStatsController` | Reads the state stores, for a dashboard |
| `HomeController` | Says that the app is running |

## Without ZooKeeper

Kafka 4.0 and newer do not use ZooKeeper. Stop the first setup, then start the modern one. The Java code stays the same.

```bash
docker compose down
```

```bash
docker compose -f docker-compose-kraft.yml up -d
```

## Test

This test needs no Kafka server:

```bash
./mvnw test -Dtest=FraudTopologyTest
```

`FraudDetectApplicationTests` starts the whole app, so it needs Kafka on port 9092.
# FraudDetectKafka
