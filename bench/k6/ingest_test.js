/**
 * k6 ingestion benchmark — POST /api/v1/logs
 *
 * Run:
 *   k6 run --env DATA_FILE=../data/logs.ndjson bench/k6/ingest_test.js
 *
 * Or with inline options:
 *   k6 run -e BASE_URL=http://localhost:8080 \
 *           -e VUS=10 -e DURATION=60s \
 *           bench/k6/ingest_test.js
 *
 * Outputs:
 *   - http_req_duration (p95) → "log ingestion p95 latency"
 *   - http_reqs / duration   → "events/sec ingestion throughput"
 *   - check_success_rate     → share of 200 OK responses
 */

import http from "k6/http";
import { check, sleep } from "k6";
import { Counter, Trend } from "k6/metrics";
import { SharedArray } from "k6/data";

// ── configuration ────────────────────────────────────────────────────────────
const BASE_URL  = __ENV.BASE_URL  || "http://localhost:8080";
const VUS       = parseInt(__ENV.VUS      || "10");
const DURATION  = __ENV.DURATION  || "60s";
const DATA_FILE = __ENV.DATA_FILE || null;

export const options = {
  vus:      VUS,
  duration: DURATION,
  summaryTrendStats: ["avg", "min", "med", "max", "p(50)", "p(95)", "p(99)"],
  thresholds: {
    http_req_duration: ["p(95)<2000"],   // 2 s soft threshold — adjust for your machine
    http_req_failed:   ["rate<0.01"],    // <1 % errors
    checks:            ["rate==1"],
  },
};

// ── static payload pool (deterministic, no runtime file I/O required) ────────
// Small fallback pool; set DATA_FILE to exercise generated data.
const STATIC_POOL = [
  { timestamp:"2026-01-01T00:00:00Z", service:"checkout", env:"bench", severity:"ERROR", message:"NullPointerException processing order 54288 for user 5628", traceId:"2d5b9cc5-8f48-9dd3-97e5-7264c0cb2af5" },
  { timestamp:"2026-01-01T00:00:01Z", service:"payment",  env:"bench", severity:"WARN",  message:"Timeout after 12450ms waiting for upstream service response", traceId:"3a1c7ff2-0011-beef-cafe-deadbeef0001" },
  { timestamp:"2026-01-01T00:00:02Z", service:"auth",     env:"bench", severity:"ERROR", message:"Authentication failed for user 4312: invalid credentials", traceId:"c0ffee01-0002-0003-0004-000000000005" },
  { timestamp:"2026-01-01T00:00:03Z", service:"order",    env:"bench", severity:"INFO",  message:"Cache miss for key user:7788 — falling back to database", traceId:"11111111-2222-3333-4444-555555555556" },
  { timestamp:"2026-01-01T00:00:04Z", service:"notify",   env:"bench", severity:"ERROR", message:"Connection refused to database host db-3.internal on port 5432", traceId:"aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeef" },
  { timestamp:"2026-01-01T00:00:05Z", service:"checkout", env:"bench", severity:"WARN",  message:"Rate limit exceeded for client client-12: 314 requests in 60s", traceId:"feedface-0000-0001-0002-000000000003" },
  { timestamp:"2026-01-01T00:00:06Z", service:"payment",  env:"bench", severity:"ERROR", message:"Payment declined for order 83421: insufficient funds", traceId:"baadf00d-0000-0000-0000-000000000001" },
  { timestamp:"2026-01-01T00:00:07Z", service:"auth",     env:"bench", severity:"ERROR", message:"Transaction 7654321 rolled back due to deadlock", traceId:"deadc0de-0001-0002-0003-000000000004" },
];

// ── helpers ───────────────────────────────────────────────────────────────────
const ingestErrors = new Counter("signalflow_ingest_errors");
const ingestOk     = new Counter("signalflow_ingest_ok");
const ingestDur    = new Trend("signalflow_ingest_duration_ms", true);

const pool = DATA_FILE ? new SharedArray("benchmark events", () => {
  const rows = open(DATA_FILE).split("\n").filter((line) => line.trim().length > 0);
  if (rows.length === 0) throw new Error("DATA_FILE contains no events");
  return rows.map((line) => JSON.parse(line));
}) : STATIC_POOL;

function makePayload(vu, iter) {
  const base = pool[(vu * 100 + iter) % pool.length];
  return Object.assign({}, base, { timestamp: new Date().toISOString() });
}

// ── default function (called once per VU iteration) ──────────────────────────
export default function () {
  const payload = makePayload(__VU, __ITER);
  const body    = JSON.stringify(payload);
  const headers = {
    "Content-Type":    "application/json",
    "X-Correlation-Id": `bench-vu${__VU}-iter${__ITER}`,
  };

  const res = http.post(`${BASE_URL}/api/v1/logs`, body, { headers });

  const ok = check(res, {
    "status 200": (r) => r.status === 200,
    "has fingerprint": (r) => {
      try { return JSON.parse(r.body).fingerprint !== undefined; } catch { return false; }
    },
  });

  ingestDur.add(res.timings.duration);
  if (ok) {
    ingestOk.add(1);
  } else {
    ingestErrors.add(1);
  }

  sleep(0.01); // 10 ms think time — keeps throughput realistic
}

export function handleSummary(data) {
  const ts     = new Date().toISOString().replace(/[:.]/g, "-");
  const fname  = `bench/results/ingest-${ts}.json`;
  return {
    [fname]: JSON.stringify(data, null, 2),
    stdout:  textSummary(data),
  };
}

function textSummary(data) {
  const m   = data.metrics;
  const dur = m["http_req_duration"];
  const rps = m["http_reqs"];
  return [
    "── SignalFlow Ingest Benchmark ──────────────────────",
    `  Total requests : ${rps ? rps.values.count : "n/a"}`,
    `  Duration (wall) : ${data.state.testRunDurationMs / 1000}s`,
    `  Throughput      : ${rps ? (rps.values.count / (data.state.testRunDurationMs / 1000)).toFixed(1) : "n/a"} req/s`,
    `  p50 latency     : ${dur ? dur.values["p(50)"].toFixed(1) : "n/a"} ms`,
    `  p95 latency     : ${dur ? dur.values["p(95)"].toFixed(1) : "n/a"} ms`,
    `  p99 latency     : ${dur ? dur.values["p(99)"].toFixed(1) : "n/a"} ms`,
    "─────────────────────────────────────────────────────",
  ].join("\n");
}
