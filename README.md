# notification-service

Stores notifications per person. Part of the self service portal. Runs on port 8085.

The UI never calls this service directly: every call comes through the BFF
(`self-service-portal`). Notifications arrive as events on the Kafka topic `portal.notifications`; redelivered events are
dropped by `eventId`. Needs Kafka: `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`).

Approval reminders carry their request ID. After an approver successfully decides or delegates, a
resolution event marks only that recipient's reminders for that request as read; requester outcome
notifications remain unread until the requester views or marks them read.

## Build and run

Needs Java 21 and Maven, and the shared library installed first:

```
(cd ../portal-common && mvn install)
mvn spring-boot:run
```

Docker image (needs `../portal-common` as a build context):

```
docker build --build-context portal-common=../portal-common -t ssp-notification-service .
```

To run the whole portal locally, use `docker compose up --build -d` in `../self-service-portal`.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| (none) | | The `docker` profile reads `DB_HOST`, `DB_USER`, `DB_PASSWORD` for PostgreSQL |
