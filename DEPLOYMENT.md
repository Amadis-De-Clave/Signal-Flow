# Deployment

The project README records an earlier Render deployment; its current status has not
been verified. This guide describes how to run the container with a managed database
if needed. It does not create or require a public deployment.

## Render or another container platform

Build from the `ingest-java` directory using its `Dockerfile`. Configure the following
environment variables from the provider's secret manager:

```text
DATABASE_URL=jdbc:postgresql://<managed-db-host>:5432/<database>
DATABASE_USER=<database-user>
DATABASE_PASSWORD=<secret>
PORT=<provider-assigned-port>
```

Allow outbound access from the service to the managed database and use the provider's
health check at `/actuator/health/readiness`. Flyway applies schema migrations during
application startup. Keep database backups and verify a restore before accepting
important log data.

Health detail output is hidden by default. Set `HEALTH_SHOW_DETAILS=always` only when
access to the endpoint is restricted to trusted operators.

Console logs are JSON-encoded, including correlation IDs and exceptions. Service,
environment and severity values are logged; database errors may also include
diagnostic details. Stored raw messages, identifiers and idempotency records can
contain sensitive data. Limit access and configure retention and backups according
to your own requirements; this project does not delete data automatically.

## Checking existing aggregate counts

Older versions could assign a timestamp that PostgreSQL rounded into the next
minute to the previous minute's aggregate. The fix applies to new events and does
not rewrite existing data. The following **read-only** check compares stored raw
events with aggregates, including missing buckets. It scans both tables, so run it
only when the database can tolerate the load:

```sql
WITH raw AS (
    SELECT date_trunc('minute', event_time AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' AS bucket_start,
           service, env, fingerprint, count(*) AS raw_count
    FROM log_events
    GROUP BY 1, 2, 3, 4
)
SELECT coalesce(raw.bucket_start, a.bucket_start) AS bucket_start,
       coalesce(raw.service, a.service) AS service,
       coalesce(raw.env, a.env) AS env,
       coalesce(raw.fingerprint, a.fingerprint) AS fingerprint,
       coalesce(raw.raw_count, 0) AS raw_count,
       coalesce(a.event_count, 0) AS aggregate_count
FROM raw
FULL OUTER JOIN fingerprint_minute_agg a
    ON a.bucket_start = raw.bucket_start AND a.service = raw.service
    AND a.env = raw.env AND a.fingerprint = raw.fingerprint
WHERE coalesce(raw.raw_count, 0) <> coalesce(a.event_count, 0);
```

Differences can have other causes, including removed raw data. Investigate and
back up the database before choosing a repair; the project does not provide an
automatic rebuild and the check cannot prove the correctness of individual messages.

## Docker Compose with a managed database

For a Docker host, provide the database settings in an untracked `.env` file, then run:

```sh
docker compose -f docker-compose.production.yml up --build -d
```

The service binds to loopback for a TLS-terminating reverse proxy. Restrict the
database to the service network and use a managed secret store where possible. Do not
publish Actuator metrics endpoints to the public internet.

## Access control limitation

The ingestion API does not currently authenticate clients. Do not expose its ingestion
or query routes directly to untrusted users. Add an authenticated gateway, TLS, and
shared rate limiting before public use; configure that gateway to deny direct access
to the container and to allow only the Actuator health routes required by the hosting
platform.
