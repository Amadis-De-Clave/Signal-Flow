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
