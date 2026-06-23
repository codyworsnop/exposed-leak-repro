package com.figure.r2dbc.stress

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.ints.shouldBeGreaterThan
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.reactor.awaitSingleOrNull
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono

class ExposedR2dbcLeakControlTest : FunSpec({
    test("[control] raw r2dbc + cancellation does not leak under the same workload") {
        val container = startPostgres()
        try {
            PoolHarness(
                container,
                maxSize = POOL_MAX_SIZE,
                connectionFactoryWrapper = SLOW_BEGIN_100MS,
            ).use { harness ->
                runBlocking {
                    seedRawSchema(harness, SEED_ROWS)

                    val scenario = runCancellationStressScenario(
                        harness = harness,
                        label = "[control] raw r2dbc",
                        fanoutPerTick = CONTROL_FANOUT_PER_TICK,
                    ) {
                        rawSelectOne(harness)
                    }

                    (scenario.counters.timeoutCancels.get() + scenario.counters.explicitCancels.get()) shouldBeGreaterThan 0
                    val settleSamples = synchronized(scenario.snapshot.acquiredSamples) {
                        scenario.snapshot.acquiredSamples.takeLast(settleDurationSeconds.toInt().coerceAtLeast(1))
                    }
                    settleSamples.maxOrNull() shouldBe 0
                    scenario.report.finalAcquired shouldBe 0
                    scenario.report.finalIdle shouldBe scenario.report.finalAllocated
                }
            }
        } finally {
            container.stop()
        }
    }
})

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

private suspend fun rawSelectOne(harness: PoolHarness): Int? =
    rawSuspendTransaction(harness) { conn ->
        Flux.from(conn.createStatement("SELECT id FROM stress_payload LIMIT 1").execute())
            .flatMap { result ->
                result.map { row, _ -> row.get("id", Int::class.javaObjectType) }
            }
            .next()
            .awaitSingleOrNull()
    }

private suspend fun <T> rawSuspendTransaction(
    harness: PoolHarness,
    block: suspend (io.r2dbc.spi.Connection) -> T,
): T {
    val conn = Mono.from(harness.pool.create()).awaitSingle()
    var closeInFinally = true
    try {
        try {
            Mono.from(conn.beginTransaction()).awaitSingleOrNull()
        } catch (t: Throwable) {
            closeInFinally = false
            withContext(NonCancellable) {
                runCatching { Mono.from(conn.close()).awaitSingleOrNull() }
            }
            throw t
        }
        return try {
            val result = block(conn)
            Mono.from(conn.commitTransaction()).awaitSingleOrNull()
            result
        } catch (t: Throwable) {
            withContext(NonCancellable) {
                runCatching { Mono.from(conn.rollbackTransaction()).awaitSingleOrNull() }
            }
            throw t
        }
    } finally {
        if (closeInFinally) {
            withContext(NonCancellable) {
                Mono.from(conn.close()).awaitSingleOrNull()
            }
        }
    }
}
