# SignalFlow Benchmark Guide

Local benchmarking tools for the SignalFlow log-ingestion service. Results
depend on the machine, dataset, and database state; no performance is implied.

---

## Prerequisites

| Tool | Version | Install |
|------|---------|---------|
| Docker + Compose | v2 | https://docs.docker.com/get-docker/ |
| Python 3 | ≥ 3.10 | stdlib only — no pip installs needed |
| k6 | ≥ 0.46 | https://k6.io/docs/get-started/installation/ |
| curl | any | usually pre-installed |

---

## Run Order Checklist

Use an isolated local database, not one containing important or unrelated data.
The benchmark inserts events and does not remove them.

- [ ] **1. Start the stack**
  ```bash
  docker compose up --build -d
  ```
  Wait for the health check to pass:
  ```bash
  curl http://localhost:8080/actuator/health
  # → {"status":"UP"}
  ```

- [ ] **2. Run the full benchmark suite (automated)**
  ```bash
  bash bench/run_bench.sh
  ```
  The script generates a seeded dataset with recent timestamps, ingests it,
  runs the ingestion and query workloads, and prints a summary. It fails if
  warm-up fails or if the ranked queries do not return a `bench` group.

  **Or run each step individually:**

- [ ] **3. Generate deterministic test data**
  ```bash
  mkdir -p bench/data
  python3 bench/gen_logs.py \
    --count 10000 \
    --seed 42 \
    --dup-ratio 0.3 \
    --end-time "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --out bench/data/logs.ndjson
  ```
  The seed and end time determine the dataset. `dup-ratio` controls the probability of
  copying an event, not the measured grouping accuracy.

  Load the generated events before testing queries; the automated script does
  this for you. Create `bench/results` before running k6 individually.

- [ ] **4. Ingestion throughput benchmark**
  ```bash
  k6 run \
    -e BASE_URL=http://localhost:8080 \
    -e DATA_FILE="$PWD/bench/data/logs.ndjson" \
    -e VUS=10 \
    -e DURATION=60s \
    bench/k6/ingest_test.js
  ```
  Record request latency, request rate, and failures together. k6 uses the
  generated message pool and assigns current event timestamps.

- [ ] **5. Ranked incident query p95 latency benchmark**
  ```bash
  k6 run \
    -e BASE_URL=http://localhost:8080 \
    -e VUS=5 \
    -e DURATION=30s \
    bench/k6/query_test.js
  ```
  Record: **`http_req_duration p(95)`** for `GET /api/v1/groups/top`.

- [ ] **6. Fingerprint counters from Prometheus**
  ```bash
  curl -s http://localhost:8080/actuator/prometheus \
    | grep -E 'signalflow_(dedup|ingest)_'
  ```
  These are cumulative process counters, not a measure of grouping correctness
  or exact unique-event counts. Retries and concurrent requests can affect them.

- [ ] **7. Minute-bucket aggregation latency check**
  ```bash
  curl -s http://localhost:8080/actuator/prometheus \
    | grep signalflow_query_latency
  ```
  The `bucket_mode="unbucketed"` tag labels the query timer. The query combines
  complete-minute aggregates with raw events in boundary minutes. A p95 cannot
  be inferred from timer count and sum alone.

---

## Expected Output Examples

### Health endpoint
```json
{
  "status": "UP",
  "components": {
    "db":        { "status": "UP" },
    "livenessState":  { "status": "UP" },
    "readinessState": { "status": "UP" }
  }
}
```

### Prometheus metrics (excerpt)
```
signalflow_ingest_events_total 10000.0
signalflow_ingest_errors_total 0.0
signalflow_ingest_latency_seconds_count 10000.0
signalflow_ingest_latency_seconds_sum 4.231
signalflow_dedup_total_total 10000.0
signalflow_dedup_hits_total 2987.0
signalflow_query_latency_seconds_count{bucket_mode="unbucketed"} 450.0
signalflow_query_latency_seconds_max{bucket_mode="unbucketed"} 0.041
```

### k6 ingest summary (example)
```
── SignalFlow Ingest Benchmark ──────────────────────
  Total requests :  5820
  Duration (wall) : 60s
  Throughput      :  97.0 req/s
  p50 latency     :  42.1 ms
  p95 latency     : 134.7 ms
  p99 latency     : 210.3 ms
─────────────────────────────────────────────────────
```

### k6 query summary (example)
```
── SignalFlow Ranked Query Benchmark ────────────────
  Total requests :  288
  Duration (wall) : 30s
  Throughput      :  9.6 req/s
  p50 latency     :  18.4 ms
  p95 latency     :  37.2 ms
  p99 latency     :  58.6 ms
─────────────────────────────────────────────────────
```

---

## Quick-Fill Results Table

Copy this table into your notes after each benchmark run:

| Metric | Value | Notes |
|--------|-------|-------|
| Log ingestion throughput | _____ events/sec | k6 `http_reqs/s`, 10 VUs, 60 s |
| Ingestion p95 latency | _____ ms | k6 `http_req_duration p(95)` |
| Ranked query p95 latency | _____ ms | k6 `http_req_duration p(95)` |
| Workload | _____ | dataset size, seed, duplicate probability, end time, VUs and duration |
| Stack | Spring Boot 3.3 + PostgreSQL 17 | local Docker |

---

## Benchmark Notes

> **Machine / date / dataset caveat:**  
> Numbers above are illustrative examples only. Actual values depend on hardware,
> JVM warm-up state, Docker resource limits, and dataset size.  
> Record your machine spec (CPU cores, RAM, SSD/HDD) and the date alongside results.
> A fixed seed and end time reproduce generated input. The automated script uses
> the current time, and k6 assigns current timestamps to its ingestion requests.
> Existing data, concurrent workload, and repeated runs also affect results.
> The query check requires at least one `bench` group in the top 20; it does not
> prove the database has a particular size or distribution.

---

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| `curl: health check failed` | Run `docker compose up --build` and wait ~10 s |
| `k6: command not found` | Install k6: https://k6.io/docs/get-started/installation/ |
| Prometheus metrics missing | Ensure `management.endpoints.web.exposure.include` includes `prometheus` in `application.yml` |
| High error rate in k6 | Reduce VUs or check service logs: `docker compose logs ingest` |
