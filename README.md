# Exposed R2DBC connection leak repro

Minimal repro for [Exposed 1.3.0](https://github.com/JetBrains/Exposed) leaking pooled connections when `beginTransaction()` fails inside `R2dbcConnectionImpl.withConnection` before `localConnection` is assigned — most often from coroutine cancellation during the acquire/begin window.

## Requirements

- Java 21+
- Docker (Testcontainers Postgres 16)

## Run

```bash
./gradlew test --tests "com.figure.r2dbc.stress.ExposedR2dbcLeakReproTest"
```

## What to expect

On **broken Exposed** (e.g. 1.3.0 from Maven Central): test **passes** — `pool.acquiredSize()` stays above 0 after workload + settle.

On **fixed Exposed**: test **fails** on `acquiredSize() shouldBeGreaterThan 0` because the pool reconciles.

The test uses a 100ms `SlowBegin` wrapper so cancellation reliably lands in the begin window (loopback Postgres alone is too fast). Primary leak signal is **`acquired > 0` after settle**, not ghost count.

## Validate a fix

Publish patched `exposed-r2dbc` to `mavenLocal()` and add `mavenLocal()` to `repositories` in `build.gradle.kts`, or bump the dependency version.

## Versions

| Artifact | Version |
|----------|---------|
| Kotlin | 2.3.20 |
| Exposed | 1.3.0 |
| r2dbc-pool | 1.0.2.RELEASE |
| r2dbc-postgresql | 1.0.7.RELEASE |
| kotlinx-coroutines | 1.11.0 |
