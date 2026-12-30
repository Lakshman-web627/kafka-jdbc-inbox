# JDBC Inbox for Kafka consumers

**Early public preview.** Apache-2.0 licensed. Not yet a stable release; validate the integration and transaction contract before production use.

A small Java 21, PostgreSQL-specific transactional inbox to reduce accidental duplicate database writes in Kafka consumers. It intentionally has no Kafka client or Spring dependency: your application owns deserialization, acknowledgment, retry and dead-letter policies.

## Why?

Kafka consumers can receive the same event more than once. If a worker commits its database transaction then crashes before acknowledging the Kafka record, the next delivery must not repeat the side effect. In the same PostgreSQL database as the business state, record a stable event identity and apply the database change atomically. Re-delivery checks the fingerprint; the same identity with changed content raises a conflict instead of hiding a producer bug.

```mermaid
flowchart TD
    A[Record delivered] --> B[Begin DB transaction]
    B --> C{Insert unique scope + event ID}
    C -->|Inserted| D[Apply business SQL on same connection]
    C -->|Already present| E{Same SHA-256 payload?}
    E -->|Yes| F[Commit no-op]
    E -->|No| G[Rollback and surface conflict]
    D -->|Success| H[Commit receipt and change]
    D -->|Failure| I[Rollback both]
    H --> J[Acknowledge Kafka]
    F --> J
    G --> K[No ack; explicit conflict handling]
    I --> L[No ack; retry]
```

## Quick start

Requires Java 21, PostgreSQL, a JDBC driver and any correctly configured pooling DataSource. The library itself uses only JDK APIs.

1. Apply [V001__jdbc_inbox.sql](schema/V001__jdbc_inbox.sql) with your migration tool in the target database.
2. Build a local jar with `bash build.sh`. No package registry artifact exists.
3. Add the jar to your application's classpath.
4. Construct `new TransactionalInbox(dataSource)` and pass the **stable event ID**, a logical consumer namespace, exact raw payload bytes (or a documented canonical representation) and a handler that only executes SQL on the supplied connection.
5. Acknowledge only after `process` returns. Handle exceptions in your Kafka error-handling policy.

```java
var inbox = new TransactionalInbox(dataSource);
var result = inbox.process("inventory-projection-v1", eventId, rawPayload, connection -> {
    try (var stmt = connection.prepareStatement(
            "UPDATE inventory SET quantity = quantity + ? WHERE sku = ?")) {
        stmt.setInt(1, quantity);
        stmt.setString(2, sku);
        if (stmt.executeUpdate() != 1) throw new SQLException("Unknown SKU");
    }
});
acknowledgment.acknowledge(); // only for APPLIED or verified ALREADY_APPLIED
```

Use a manual acknowledgment mode and a listener configuration that does not acknowledge failed calls. Do not skip an offset while earlier records in the same partition have failed. Choose a retry or dead-letter policy compatible with ordered processing. Commit ambiguity (network failure during commit) is deliberately surfaced as an exception, so re-delivery verifies the receipt before doing work.

## Transaction and identity contract

- Scope and event ID identify a logical operation, not a consumer process instance. A producer-generated immutable UUID is preferred. A Kafka topic-partition-offset identity only deduplicates re-delivery of the exact record, not publisher duplicates.
- SHA-256 is used to detect different content under the same identity, not as authentication. Hash the representation the producer guarantees is stable; exclude mutable transport headers.
- Different scopes can independently consume the same event. Do not reuse scope across unrelated business side effects.
- DataSource must provide a clean auto-commit connection and reset session state on return. PostgreSQL READ COMMITTED is required so the conflict check observes the committed row. Set statement and connection timeouts in the app.
- The handler **must not** close or commit/roll back the connection, alter its transaction settings, use an independent transaction, perform network requests, send email, publish Kafka records, or make any other external effect.
- There is no atomic DB/Kafka transaction here; database changes are idempotent only within the stated contract and retention horizon. For downstream events, write an outbox record in the same SQL transaction and deliver separately.
- Keep receipts as long as an event can be replayed. There is no automatic cleanup. Deleting receipts can allow old effects to run again.
- Payload conflicts are semantic failures: alert/triage them rather than silently acknowledging them. Do not store sensitive payloads in the inbox table.
- No Spring-managed transaction support, reactive driver, automatic DLT, schema versioning tool, telemetry, or exactly-once external API calls are implemented in this prototype.

## Tests and workflow

`bash run-tests.sh` compiles the library and tests with Java 21, and runs eight deterministic offline tests of the JDBC interaction contract. These tests use a protocol double, not a PostgreSQL server.

Real PostgreSQL integration test (use a disposable test database; it creates and drops its own random schema):

```sh
export RUN_POSTGRES_TESTS=1
export PG_JDBC_JAR=/path/to/postgresql-jdbc.jar
export PG_TEST_URL=jdbc:postgresql://localhost:5432/testdb
export PG_TEST_USER=testuser
# Supply PG_TEST_PASSWORD securely through your environment; never commit it.
bash run-tests.sh
```

The integration test exercises actual duplicate detection, payload conflict, rollback/retry and concurrent same-ID delivery. CI is configured to use an ephemeral PostgreSQL service. **Verified on 30 December 2026:** all eight offline tests passed on Java 21; the real PostgreSQL 16.16 integration test with JDBC 42.7.15 also passed (duplicate, payload conflict, rollback/retry and concurrent delivery). Hosted GitHub CI results will be visible under Actions once the workflow runs.

## Proposed scope and roadmap

- **M0 – now:** isolated core, SQL migration, tests and documented semantics.
- **M1 – next:** review API, licensing, failure semantics and secrets; verify reproducible build and supported version matrix. PostgreSQL 16.16 integration is locally verified. Publish a tagged release only after review.
- **M2:** gather real developer feedback, add a Spring Boot/Spring Kafka sample and Testcontainers end-to-end tests with Kafka re-delivery and PostgreSQL concurrency, explicit failure handling and metrics.
- **M3:** establish real maintenance: triage issues, respond to PRs, security updates, compatibility testing, documented releases and a changelog. Track verifiable evidence, never fabricate activity.
- **M4:** maintain the project with genuine issues, fixes, compatibility testing and documented releases.

## License and contribution

Licensed under Apache License 2.0. See CONTRIBUTING.md and SECURITY.md.
