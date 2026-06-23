package com.figure.r2dbc.stress

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldNotBeEmpty
import io.kotest.matchers.ints.shouldBeGreaterThan
import kotlinx.coroutines.runBlocking
import org.jetbrains.exposed.v1.core.Table
import org.jetbrains.exposed.v1.core.vendors.PostgreSQLDialect
import org.jetbrains.exposed.v1.r2dbc.R2dbcDatabase
import org.jetbrains.exposed.v1.r2dbc.R2dbcDatabaseConfig
import org.jetbrains.exposed.v1.r2dbc.SchemaUtils
import org.jetbrains.exposed.v1.r2dbc.insert
import org.jetbrains.exposed.v1.r2dbc.selectAll
import org.jetbrains.exposed.v1.r2dbc.transactions.TransactionManager
import org.jetbrains.exposed.v1.r2dbc.transactions.suspendTransaction
import kotlinx.coroutines.flow.firstOrNull

private object StressTable : Table("stress_payload") {
    val id = integer("id").autoIncrement()
    val body = text("body")
    override val primaryKey = PrimaryKey(id)
}

/**
 * Runs in its own spec so a leaked pool from this test cannot pollute the raw-r2dbc
 * control spec when Gradle executes the full suite.
 */
class ExposedR2dbcLeakBugTest : FunSpec({
    test("[bug] Exposed suspendTransaction + cancellation leaks via the begin-window race") {
        val container = startPostgres()
        try {
            PoolHarness(
                container,
                maxSize = POOL_MAX_SIZE,
                connectionFactoryWrapper = SLOW_BEGIN_100MS,
            ).use { harness ->
                val database = R2dbcDatabase.connect(
                    connectionFactory = harness.pool,
                    databaseConfig = R2dbcDatabaseConfig { explicitDialect = PostgreSQLDialect() },
                )
                try {
                    runBlocking {
                        seedExposedSchema()

                        val scenario = runCancellationStressScenario(
                            harness = harness,
                            label = "[bug] Exposed suspendTransaction",
                            fanoutPerTick = BUG_FANOUT_PER_TICK,
                        ) {
                            suspendTransaction { StressTable.selectAll().limit(1).firstOrNull() }
                        }

                        (scenario.counters.timeoutCancels.get() + scenario.counters.explicitCancels.get()) shouldBeGreaterThan 0
                        scenario.report.leakSignals.shouldNotBeEmpty()
                        scenario.report.finalAcquired shouldBeGreaterThan 0
                    }
                } finally {
                    TransactionManager.closeAndUnregister(database)
                }
            }
        } finally {
            container.stop()
        }
    }
})

private suspend fun seedExposedSchema() {
    suspendTransaction {
        SchemaUtils.create(StressTable)
        repeat(SEED_ROWS) { i -> StressTable.insert { it[body] = "row-$i" } }
    }
}
