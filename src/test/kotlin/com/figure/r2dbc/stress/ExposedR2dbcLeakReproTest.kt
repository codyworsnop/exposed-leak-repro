package com.figure.r2dbc.stress

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.ints.shouldBeLessThanOrEqual
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.reactor.awaitSingleOrNull
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.jetbrains.exposed.v1.core.Table
import org.jetbrains.exposed.v1.core.vendors.PostgreSQLDialect
import org.jetbrains.exposed.v1.r2dbc.R2dbcDatabase
import org.jetbrains.exposed.v1.r2dbc.R2dbcDatabaseConfig
import org.jetbrains.exposed.v1.r2dbc.SchemaUtils
import org.jetbrains.exposed.v1.r2dbc.insert
import org.jetbrains.exposed.v1.r2dbc.selectAll
import org.jetbrains.exposed.v1.r2dbc.transactions.suspendTransaction
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/* ----------------------------- Test constants ---------------------------- */

private const val WORKLOAD_DURATION_SECONDS = 30L
private const val SETTLE_DURATION_SECONDS = 30L
private const val FANOUT_PER_TICK = 20
private const val TICK_MS = 50L
private const val POOL_MAX_SIZE = 3
private const val SEED_ROWS = 2_000

/* ------------------------------ Test tables ------------------------------ */

private object StressTable : Table("stress_payload") {
    val id = integer("id").autoIncrement()
    val body = text("body")
    override val primaryKey = PrimaryKey(id)
}

/* -------------------------------- Tests ---------------------------------- */

class ExposedR2dbcLeakReproTest : FunSpec({
    /**
     * **The bug.** Exposed's `suspendTransaction { ... }` wrapped in
     * `withTimeoutOrNull` and `Job.cancel()`. The 100ms SlowBegin widening
     * makes cancellations land in the begin-transaction race window inside
     * `R2dbcConnectionImpl.withConnection`. Connections are acquired from
     * the pool but never released — `acquired` climbs and sticks at the
     * pool ceiling, and "Connection acquisition timed out" warnings appear
     * for subsequent attempts.
     */
    test("[bug] Exposed suspendTransaction + cancellation leaks via the begin-window race") {
        val container = startPostgres()
        try {
            PoolHarness(
                container,
                maxSize = POOL_MAX_SIZE,
                connectionFactoryWrapper = SLOW_BEGIN_100MS,
            ).use { harness ->
                R2dbcDatabase.connect(
                    connectionFactory = harness.pool,
                    databaseConfig = R2dbcDatabaseConfig { explicitDialect = PostgreSQLDialect() },
                )

                runBlocking {
                    seedExposedSchema()

                    val snapshot = PoolSnapshotLogger(harness).also { it.start() }
                    val counters = WorkloadCounters()

                    try {
                        runCancellationWorkload(counters) {
                            suspendTransaction { StressTable.selectAll().limit(1).firstOrNull() }
                        }
                        delay(SETTLE_DURATION_SECONDS.seconds)
                    } finally {
                        snapshot.stop()
                    }

                    val r = report(harness, snapshot)
                    counters.print("[bug] Exposed suspendTransaction")
                    r.printVerdict("[bug] Exposed suspendTransaction")
                    // No assertion — we *want* this to show leak signals when the bug is present.
                    // If r.leakSignals.isEmpty() here, the race window wasn't hit.
                }
            }
        } finally {
            container.stop()
        }
    }
})

/* ----------------------------- Workload runner --------------------------- */

/**
 * Counters captured during a cancellation-pressure run, printed at end of test.
 */
private class WorkloadCounters {
    val succeeded = AtomicInteger(0)
    val timeoutCancels = AtomicInteger(0)
    val explicitCancels = AtomicInteger(0)
    val failures = AtomicInteger(0)

    fun print(label: String) {
        println("---")
        println("$label workload counters:")
        println("  Succeeded:            ${succeeded.get()}")
        println("  withTimeout cancels:  ${timeoutCancels.get()}")
        println("  Explicit job cancels: ${explicitCancels.get()}")
        println("  Failures:             ${failures.get()}")
        println("---")
    }
}

/**
 * Drives [WORKLOAD_DURATION_SECONDS] of high-fanout cancellation pressure
 * against [transaction]. Two pressure patterns interleaved:
 *
 *  - `withTimeoutOrNull(random 1–200ms)` around [transaction]
 *  - `Job.cancel()` at a random delay 1–200ms after launch
 *
 * Both sweep the entire begin-transaction race window so we don't depend on
 * a single cancellation timing landing in the right place.
 */
private suspend fun runCancellationWorkload(
    counters: WorkloadCounters,
    transaction: suspend () -> Any?,
) = coroutineScope {
    val end = System.nanoTime() + WORKLOAD_DURATION_SECONDS.seconds.inWholeNanoseconds
    while (System.nanoTime() < end) {
        repeat(FANOUT_PER_TICK) {
            launch {
                val timeoutMs = Random.nextLong(1, 200)
                runCatching {
                    val result = withTimeoutOrNull(timeoutMs.milliseconds) { transaction() }
                    if (result == null) counters.timeoutCancels.incrementAndGet()
                    else counters.succeeded.incrementAndGet()
                }.onFailure { counters.failures.incrementAndGet() }
            }
            launch {
                val cancelAfter = Random.nextLong(1, 200)
                val job = launch {
                    runCatching { transaction() }
                        .onSuccess { counters.succeeded.incrementAndGet() }
                        .onFailure { counters.failures.incrementAndGet() }
                }
                delay(cancelAfter.milliseconds)
                if (job.isActive) {
                    job.cancel()
                    counters.explicitCancels.incrementAndGet()
                }
            }
        }
        delay(TICK_MS.milliseconds)
    }
}

/* ------------------------------ Schema seeds ----------------------------- */

/** Seeds [StressTable] via Exposed for the bug and fix tests. */
private suspend fun seedExposedSchema() {
    suspendTransaction {
        SchemaUtils.create(StressTable)
        repeat(SEED_ROWS) { i -> StressTable.insert { it[body] = "row-$i" } }
    }
}

/** Seeds the same shape via raw r2dbc for the baseline and control tests. */
private suspend fun seedRawSchema(harness: PoolHarness, rowCount: Int) {
    harness.withConnection { conn ->
        execUpdate(conn, "DROP TABLE IF EXISTS stress_payload")
        execUpdate(
            conn,
            "CREATE TABLE stress_payload (id BIGSERIAL PRIMARY KEY, body TEXT NOT NULL)",
        )
        if (rowCount > 0) {
            val values = (1..rowCount).joinToString(",") { "('row-$it')" }
            execUpdate(conn, "INSERT INTO stress_payload (body) VALUES $values")
        }
    }
}

private suspend fun execUpdate(conn: io.r2dbc.spi.Connection, sql: String): Long =
    Flux.from(conn.createStatement(sql).execute())
        .flatMap { it.rowsUpdated }
        .reduce(0L) { a, b -> a + b }
        .awaitSingleOrNull() ?: 0L

/* ------------------------- Raw r2dbc transaction ------------------------- */

/**
 * Raw-r2dbc analogue of Exposed's `suspendTransaction { ... }`: acquire →
 * begin → block → commit (or rollback) → release. Used by the [control]
 * test to demonstrate that the bug is not in r2dbc-pool / r2dbc-postgresql —
 * the same workload shape against the same pool, written carefully, does
 * not leak.
 *
 * Rollback runs inside [NonCancellable] so a cancelled caller still drains
 * the error path cleanly. This is the pattern Exposed's `withConnection`
 * arguably *should* be using internally but isn't quite getting right.
 */
private suspend fun <T> rawSuspendTransaction(
    harness: PoolHarness,
    block: suspend (io.r2dbc.spi.Connection) -> T,
): T = harness.withConnection { conn ->
    Mono.from(conn.beginTransaction()).awaitSingleOrNull()
    try {
        val result = block(conn)
        Mono.from(conn.commitTransaction()).awaitSingleOrNull()
        result
    } catch (t: Throwable) {
        withContext(NonCancellable) {
            runCatching { Mono.from(conn.rollbackTransaction()).awaitSingleOrNull() }
        }
        throw t
    }
}
