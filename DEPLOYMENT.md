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
SIGNALFLOW_AUTH_REQUIRED=true
SIGNALFLOW_API_KEY=<random-secret>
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
to your own requirements; retention is disabled by default.

## API authentication

The local default has no authentication and is only suitable for a trusted
environment. For other environments, set `SIGNALFLOW_AUTH_REQUIRED=true` and
provide `SIGNALFLOW_API_KEY` through a secret manager. The application refuses
to start if authentication is required and the key is missing or malformed.
The key must contain 32–128 ASCII letters, digits, or `._~-`; generate a random
secret, for example with `openssl rand -hex 32`. If a valid key is configured,
authentication is enabled even if `SIGNALFLOW_AUTH_REQUIRED` is false.

Clients send `Authorization: Bearer <key>`. All routes, including metrics,
require the key except GET/HEAD requests to `/actuator/health`,
`/actuator/health/liveness`, and `/actuator/health/readiness`. Invalid or missing
credentials return HTTP 401. Configure monitoring clients accordingly.

This is a single shared key with full read/write access, not per-user
authorization, tenant isolation, or an audit system. Protect the key, rotate it
by updating all clients and restarting the service, and avoid passing it in URLs
or committing it. Use TLS, a gateway and shared rate limiting; do not expose the
container directly. The local benchmark scripts assume authentication is disabled
and should only run against an isolated local stack.

## Optional event retention

Retention is **disabled by default**. Enabling it permanently deletes data;
choose a policy and verify backups and restores first. To opt in, set:

```text
SIGNALFLOW_RETENTION_ENABLED=true
SIGNALFLOW_RETENTION_RAW_DAYS=7
SIGNALFLOW_RETENTION_AGGREGATE_DAYS=30
SIGNALFLOW_RETENTION_INTERVAL=PT1H
```

These periods are examples, not recommendations. Raw retention must be 2–36500
days, and aggregate retention must be at least the raw period and at most 36500
days. The minimum protects the 24-hour ranking window and its raw boundary
minutes. The interval is an ISO-8601 duration between one minute and seven days.
Invalid or missing periods cause startup to fail when retention is enabled.

After the first interval and at each subsequent interval, the job deletes at most
1,000 raw events and 1,000 aggregate buckets in a transaction. A PostgreSQL
advisory lock avoids overlapping jobs across instances. Deletion is based on
**event time**, not ingestion time: a late old event can be deleted on the next
run. A backlog or locked rows can delay deletion; monitor the logged batch counts
and database size. Aggregate samples can contain raw messages and remain until
aggregate retention expires.

Idempotency records are never deleted by this job and contain normalized messages
and fingerprints. Replaying a retained key returns its original response even if
the raw event has been removed. Account for these records, database backups, and
logs separately when defining data-deletion requirements.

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

Differences can have other causes, including retention of aggregates longer than
raw events. Investigate and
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

## Public access limitation

The shared key alone does not make the service safe for public access. Add an
authenticated gateway, TLS, shared rate limiting, and suitable authorization before
public use; configure the gateway to deny direct access to the container and to
allow only the Actuator health routes required by the hosting platform.
