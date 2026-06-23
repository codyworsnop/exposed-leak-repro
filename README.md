# Exposed R2DBC connection leak repro

Minimal repro for [Exposed 1.3.0](https://github.com/JetBrains/Exposed) leaking R2DBC pool connections when `beginTransaction()` fails inside `R2dbcConnectionImpl.withConnection` before `localConnection` is assigned — most commonly from coroutine cancellation during the acquire/begin window.

## Requirements

- Java 21+
- Docker (Testcontainers runs Postgres 16)

## Run

Default profile (~1–2 minutes: 10s workload + 5s settle):

```bash
./gradlew test
```

Full stress profile (30s + 30s settle):

```bash
./gradlew test -Dstress.full=true
```

Single test:

```bash
./gradlew test --tests "com.figure.r2dbc.stress.ExposedR2dbcLeakBugTest"
./gradlew test --tests "com.figure.r2dbc.stress.ExposedR2dbcLeakControlTest"
```

## What to expect

### `[bug]` — Exposed `suspendTransaction` (should fail assertions on Exposed 1.3.0)

Cancellation pressure + a 100ms `SlowBegin` wrapper widens the acquire→begin window so cancelled jobs reliably land inside `withConnection` before `localConnection = cx`.

Expected output when the bug is present:

```
[bug] Exposed suspendTransaction:
  Final allocated:           3
  Final acquired:            3  (expect 0 after settle)
  Final idle:                0  (expect = allocated after settle)
  ...
  VERDICT: leak fired — signals: acquired=3
```

The test **asserts** `finalAcquired > 0` and non-empty `leakSignals`. When Exposed is patched, this test should fail (pool reconciles).

### `[control]` — raw r2dbc (should pass)

Same pool, same SlowBegin, same cancellation workload, but using a raw acquire→begin→commit/rollback→release path with `NonCancellable` cleanup. Demonstrates the leak is in Exposed, not r2dbc-pool or r2dbc-postgresql.

Expected output:

```
[control] raw r2dbc:
  Final acquired:            0  (expect 0 after settle)
  Final idle:                3  (expect = allocated after settle)
  VERDICT: pool reconciled
```

## Reading pool metrics

| Metric | Healthy after settle | This bug |
|--------|---------------------|----------|
| `acquired` | 0 | stuck at pool max (primary signal) |
| `idle` | = `allocated` | 0 |
| `ghost` (`allocated - acquired - idle`) | 0 | **also 0** — misleading name for this bug |

When connections leak from Exposed's perspective, the pool still counts them as **acquired**. Ghost stays 0 because every allocated connection is in the acquired bucket, not idle and not unaccounted for.

## Why SlowBegin?

On loopback Testcontainers Postgres, the natural acquire→begin gap is ~1–2ms — too narrow for random cancellation to hit reliably. `SlowBeginConnectionFactory` delays `beginTransaction()` by 100ms so the race becomes deterministic. Production workloads see a wider gap from network latency and auth without needing this wrapper.

## Versions

| Artifact | Version |
|----------|---------|
| Kotlin | 2.3.20 |
| Exposed | 1.3.0 |
| r2dbc-pool | 1.0.2.RELEASE |
| r2dbc-postgresql | 1.0.7.RELEASE |
| kotlinx-coroutines | 1.11.0 |
| Postgres | 16 (Testcontainers) |

## Scope

This repro exercises the **cancellation during begin** path against a **pooled** Postgres setup. The same missing `close()` on failure in `withConnection` also applies to non-pooled factories (FD leak) and to non-cancellation `beginTransaction()` failures; those paths are not covered here but hit the same code.

## Validating an Exposed fix

The `[bug]` test **passes when the leak is present** and **fails when the pool reconciles** — use it as a regression check while developing a fix:

```bash
# Publish your patched exposed-r2dbc locally, then:
./gradlew test -Dmaven.local=true   # or temporarily add mavenLocal() first in repositories
```

With a correct fix, expect `[bug]` to fail on `finalAcquired shouldBeGreaterThan 0` and `[control]` to keep passing.
