# SignalFlow

SignalFlow collects application log messages and groups similar ones together. This
helps someone see which problems are happening most often without reading every
message separately.

The current project stores logs and lists common groups. It does not yet send alerts
or use machine learning. The code is available to explore and run locally; it is
not presented as a public service.

---

## What the current version does

For readers who want the technical details, each message goes through these steps:

```
HTTP POST /api/v1/logs
      │
      ▼
  Validate required fields
      │
      ▼
  Normalize message
  (lowercase, collapse whitespace, replace UUIDs → <UUID>, numbers → <NUM>)
      │
      ▼
  Compute fingerprint
  SHA-256( service | normalizedMessage | SEVERITY )
      │
      ▼
  Persist raw event  →  log_events
  Upsert minute bucket →  fingerprint_minute_agg
      │
      ▼
  GET /api/v1/groups/top?window=15m
  (rank fingerprints separately by service and environment over the window)
```

The current version groups messages using simple text rules, not machine learning.
The ideas in the future phases section are plans, not implemented features.

---

## Repository layout

```
signalflow/
├── ingest-java/          # Spring Boot ingestion service
│   ├── src/main/java/…
│   ├── src/test/java/…
│   ├── pom.xml
│   └── Dockerfile
├── db/
│   └── migrations/       # Reference copies of SQL migrations
├── docker-compose.yml
└── README.md
```

---

## Archived deployment note

An earlier version was run on Render with a managed PostgreSQL database.

It was reported as working at the time, but the date and current availability have
not been confirmed. No public service is maintained or needed to explore this project.

The archived version used Docker, PostgreSQL, and a database setup tool called
Flyway. The current project can be run locally using the instructions below.

---

## Quick start

### Prerequisites
- Docker + Docker Compose (v2)

### Run the full stack

```bash
docker compose up --build
```

The ingest service starts on `http://localhost:8080`.  
PostgreSQL is available on `localhost:5432` (user/pass/db all `signalflow`).
Both ports bind to loopback, not all host interfaces. The credentials are for
local development only. Authentication is disabled by default; do not expose
this local stack to untrusted clients.

Flyway runs the schema migration automatically on startup.

---

## Example curl commands

### Ingest a log event

```bash
curl -s -X POST http://localhost:8080/api/v1/logs \
  -H "Content-Type: application/json" \
  -d "{
    \"timestamp\": \"$(date -u +%Y-%m-%dT%H:%M:%SZ)\",
    \"service\":   \"checkout\",
    \"env\":       \"prod\",
    \"severity\":  \"ERROR\",
    \"message\":   \"NullPointerException processing order 12345 for user 98\",
    \"traceId\":   \"f47ac10b-58cc-4372-a567-0e02b2c3d479\"
  }" | jq .
```

Expected response:

```json
{
  "fingerprint": "3a7f...c9b1",
  "normalizedMessage": "nullpointerexception processing order <NUM> for user <NUM>"
}
```

For retry-safe ingestion, optionally send `Idempotency-Key` with a unique value
for each event. Use 1–128 ASCII letters, digits, or `._~-`. A repeat with the
same key and parsed request fields returns the original response without adding
another event or incrementing its aggregate. Reusing the key with different
fields returns HTTP 409 (`IDEMPOTENCY_CONFLICT`). All fields, including optional
trace and request IDs, must match; equivalent timestamp representations refer
to the same instant.

Keys are global to this database, not scoped to a service or client. Generate
unique keys and do not place secrets in them. Key records are stored indefinitely
and consume database space; no retention or expiry job is implemented. The
guarantee applies while the key record and database state are retained. Without
the header, every accepted request creates an event, including retries. The
`signalflow.ingest.events` counter counts successful requests, including replays,
not necessarily newly stored events.

### Query top groups (last 15 minutes)

```bash
curl -s "http://localhost:8080/api/v1/groups/top?window=15m" | jq .
```

Supported windows: `15m`, `1h`, `24h`. Counts use event timestamps in the
half-open interval from now minus the window up to (but excluding) now. Each
service/environment/fingerprint combination is reported separately. Complete
minutes use aggregates; partial boundary minutes use raw events. The same
fingerprint can appear in more than one environment, so identify a result by
its service, environment, and fingerprint together. Event timestamps are stored
at PostgreSQL microsecond precision, and query bounds are compared against those
stored values.

Expected response:

```json
{
  "window": "15m",
  "groups": [
    {
      "fingerprint":       "3a7f...c9b1",
      "service":           "checkout",
      "env":               "prod",
      "severity":          "ERROR",
      "normalizedMessage": "nullpointerexception processing order <NUM> for user <NUM>",
      "sampleMessage":     "NullPointerException processing order 12345 for user 98",
      "count":             42
    }
  ]
}
```

### Investigate a group

Use the fingerprint, service, and environment from the ranking response. Replace
the example timestamps with an absolute range covering the events of interest;
`from` is inclusive and `until` is exclusive:

```bash
curl -sG "http://localhost:8080/api/v1/groups/$FINGERPRINT/events" \
  --data-urlencode "service=checkout" \
  --data-urlencode "env=prod" \
  --data-urlencode "from=2026-05-29T11:00:00Z" \
  --data-urlencode "until=2026-05-29T13:00:00Z" \
  --data-urlencode "limit=50" | jq .
```

The response contains raw messages, event timestamps, severity, trace IDs, and
request IDs. Results are ordered by event time and then ID, newest first. The
limit defaults to 50 and may be 1–100. If `nextCursor` is not null, request the
next page with the same fingerprint, service, environment, and time range, plus
`beforeTime=<nextCursor.timestamp>` and `beforeId=<nextCursor.id>`. An unknown
group or empty range returns an empty list. Pagination is not a database snapshot:
events inserted between requests can affect what later pages contain.

Raw messages and IDs may contain sensitive data. This endpoint, like the rest of
the API, has no authentication and must not be exposed to untrusted clients.

### Validation error example

```bash
curl -s -X POST http://localhost:8080/api/v1/logs \
  -H "Content-Type: application/json" \
  -d '{"service": "checkout"}' | jq .
```

```json
{
  "code": "VALIDATION_ERROR",
  "message": "Request validation failed. Fix the listed fields and retry.",
  "details": {
    "timestamp": "timestamp is required",
    "env":       "env is required",
    "severity":  "severity is required",
    "message":   "message is required"
  },
  "correlationId": "…",
  "timestamp": "…"
}
```

### Health check

```bash
curl http://localhost:8080/actuator/health
```

---

## Running tests locally

Requires Java 17 and Maven (or just Docker if you use the build image).

```bash
cd ingest-java
mvn -Dapi.version=1.44 test
```

The integration test uses **Testcontainers** to spin up a real PostgreSQL instance,
so Docker must be running. The Docker API version flag allows the currently pinned
Testcontainers version to work with Docker Engine 29. CI runs the same tests and
builds the ingestion image.

### Grouping evaluation

Run the small hand-labeled pairwise baseline with:

```bash
mvn -Dtest=GroupingEvaluationTest test
```

The test compares the existing rules with an experimental test-only preprocessing
rule that preserves some HTTP codes and normalizes durations. It prints mismatched
pairs, true/false positives, false negatives, precision, recall and F1. The labels
illustrate tradeoffs: a duration may be incidental in one message and meaningful in
another, and the candidate misses some HTTP code formats. Scores are not quality
targets: the small hand-written examples are not representative and were chosen
with these rules in mind. Review realistic, non-sensitive examples before deciding
on changes. The experimental rule is not used by ingestion; fingerprints and
existing stored events remain unchanged.

---

## DB schema

### `log_events`
Stores every accepted raw log entry.  
Indexed on `event_time`, `fingerprint`, and `(service, env, event_time)`.

### `fingerprint_minute_agg`
Pre-aggregated counts per fingerprint per minute bucket.  
Updated atomically via `INSERT … ON CONFLICT DO UPDATE`.  
Powers complete-minute `/groups/top` counts; boundary minutes use raw events.

### `ingestion_idempotency`
Stores idempotency keys, request hashes and original responses for retry safety.
Keys are not automatically deleted, including when event retention is enabled.

See [`db/migrations/V1__initial_schema.sql`](db/migrations/V1__initial_schema.sql) for the full DDL.

The raw event, its aggregate update, and any idempotency key commit in one
transaction. Integration tests exercise rollback and concurrent updates against
PostgreSQL; they do not prove fault tolerance under every failure mode.
Earlier versions could put timestamps rounded across a minute boundary in the
wrong aggregate bucket. Existing aggregates are not automatically rewritten;
see the deployment guide for a read-only consistency check.

---

## Architecture decisions

| Decision | Choice | Reason |
|---|---|---|
| DB | PostgreSQL 17 | Relational storage and transactional updates; tables are not partitioned |
| Aggregation | Write-time upsert | Uses stored counts for full minutes and raw events at window boundaries |
| Normalization | Regex (Phase 1) | Deterministic, explainable, measurable baseline for ML comparison |
| Fingerprint | SHA-256 of (service + normalizedMsg + severity) | Stable and collision-resistant |
| Framework | Spring Boot 3 + JDBC | Mature HTTP + validation + Flyway support; SQL clarity over ORM magic |

---

## Project highlights

- Built a **Java** service that saves application logs and groups similar messages.
- Used **PostgreSQL** to store messages and **Flyway** to set up the database.
- Added a health check for the service and its database.
- Packaged the app with **Docker** and tested it with a database.

An earlier cloud deployment was checked at the time, but its current status has not
been verified. A public deployment is not needed to explore or run this project.

---

## Future phases

### Grouping evaluation
- Expand the illustrative hand-labeled pairs into a representative dataset
- Compare candidate rules against the baseline before changing fingerprints
- Consider ML only if measured evidence shows that simpler rules are insufficient

### Operational backlog
- TLS, shared rate limiting, authorization boundaries, and a protected gateway before public access
- Backup/restore procedures and a deletion policy for idempotency keys
- Baseline spike alerting (`alerts` table + optional webhook)
- Backpressure: bounded in-memory queue + 429 when full
- `POST /api/v1/logs/batch` for efficient bulk ingestion

## Documentation

- [Deployment guide](DEPLOYMENT.md)
- [Benchmark Guide](bench/README.md)

