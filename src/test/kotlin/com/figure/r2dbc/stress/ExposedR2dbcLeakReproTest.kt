package com.figure.r2dbc.stress

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.ints.shouldBeGreaterThan
import io.r2dbc.pool.ConnectionPool
import io.r2dbc.pool.ConnectionPoolConfiguration
import io.r2dbc.postgresql.PostgresqlConnectionConfiguration
import io.r2dbc.postgresql.PostgresqlConnectionFactory
import io.r2dbc.spi.Connection
import io.r2dbc.spi.ConnectionFactory
import io.r2dbc.spi.ConnectionFactoryMetadata
import io.r2dbc.spi.TransactionDefinition
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import org.jetbrains.exposed.v1.core.Table
import org.jetbrains.exposed.v1.core.vendors.PostgreSQLDialect
import org.jetbrains.exposed.v1.r2dbc.R2dbcDatabase
import org.jetbrains.exposed.v1.r2dbc.R2dbcDatabaseConfig
import org.jetbrains.exposed.v1.r2dbc.SchemaUtils
import org.jetbrains.exposed.v1.r2dbc.insert
import org.jetbrains.exposed.v1.r2dbc.selectAll
import org.jetbrains.exposed.v1.r2dbc.transactions.TransactionManager
import org.jetbrains.exposed.v1.r2dbc.transactions.suspendTransaction
import org.reactivestreams.Publisher
import org.slf4j.LoggerFactory
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import reactor.core.publisher.Mono
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

private const val WORKLOAD_SECONDS = 10L
private const val SETTLE_SECONDS = 5L
private const val POOL_MAX_SIZE = 3
private const val FANOUT_PER_TICK = 20
private const val TICK_MS = 50L
private const val SEED_ROWS = 100
private const val MAX_FAILURE_LOG_LINES = 25

private val log = LoggerFactory.getLogger("LeakRepro")

private class AttemptStats {
    val timeoutCancels = AtomicInteger(0)
    val explicitCancels = AtomicInteger(0)
    private val failuresByType = ConcurrentHashMap<String, AtomicInteger>()
    private val failureLogLines = AtomicInteger(0)

    fun recordFailure(cause: Throwable) {
        val key = cause::class.simpleName ?: "Unknown"
        failuresByType.computeIfAbsent(key) { AtomicInteger(0) }.incrementAndGet()
        if (failureLogLines.incrementAndGet() <= MAX_FAILURE_LOG_LINES) {
            log.info("transaction attempt failed [{}]: {}", key, cause.message)
        }
    }

    fun totalCancels(): Int = timeoutCancels.get() + explicitCancels.get()

    fun printSummary(pool: ConnectionPool) {
        val metrics = pool.metrics.orElse(null)
        log.info("--- repro summary ---")
        log.info(
            "cancellation pressure: withTimeout={}, explicitJobCancel={}, total={}",
            timeoutCancels.get(),
            explicitCancels.get(),
            totalCancels(),
        )
        if (failuresByType.isEmpty()) {
            log.info("transaction errors: (none surfaced to caller — likely cancelled during begin)")
        } else {
            log.info(
                "transaction errors: {}",
                failuresByType.entries.joinToString { "${it.key}=${it.value.get()}" },
            )
        }
        if (metrics != null) {
            val acquired = metrics.acquiredSize()
            val allocated = metrics.allocatedSize()
            val idle = metrics.idleSize()
            val ghost = allocated - acquired - idle
            log.info(
                "pool after {}s settle: allocated={}, acquired={}, idle={}, ghost={}",
                SETTLE_SECONDS,
                allocated,
                acquired,
                idle,
                ghost,
            )
            if (acquired > 0) {
                log.info(
                    "VERDICT: leak present — {} connection(s) still acquired (expect 0 after settle on fixed Exposed)",
                    acquired,
                )
            } else {
                log.info("VERDICT: pool reconciled (fixed Exposed — this test should fail its acquired assertion)")
            }
        }
        log.info("---")
    }
}

private object StressTable : Table("stress_payload") {
    val id = integer("id").autoIncrement()
    val body = text("body")
    override val primaryKey = PrimaryKey(id)
}

/**
 * Reproduces Exposed 1.3.0 leaking a pooled connection when acquisition succeeds
 * but [io.r2dbc.spi.Connection.beginTransaction] fails inside
 * [org.jetbrains.exposed.v1.r2dbc.statements.R2dbcConnectionImpl.withConnection]
 * before `localConnection = cx` — typically from coroutine cancellation in that window.
 *
 * **Passes when the bug is present** (`acquired > 0` after settle).
 * **Fails when Exposed releases the connection on begin failure.**
 */
class ExposedR2dbcLeakReproTest : FunSpec({
    test("Exposed suspendTransaction leaks pool connections when cancelled during slow begin") {
        val container = startPostgres()
        try {
            val pool = newPool(container)
            val database = R2dbcDatabase.connect(
                connectionFactory = pool,
                databaseConfig = R2dbcDatabaseConfig { explicitDialect = PostgreSQLDialect() },
            )
            try {
                runBlocking {
                    seedSchema()

                    val stats = AttemptStats()
                    log.info(
                        "starting {}s cancellation workload (pool max={}, slowBegin=100ms)",
                        WORKLOAD_SECONDS,
                        POOL_MAX_SIZE,
                    )
                    runCancellationWorkload(stats) {
                        suspendTransaction { StressTable.selectAll().limit(1).firstOrNull() }
                    }
                    delay(SETTLE_SECONDS.seconds)

                    stats.printSummary(pool)
                    stats.totalCancels() shouldBeGreaterThan 0
                    pool.metrics.orElseThrow().acquiredSize() shouldBeGreaterThan 0
                }
            } finally {
                TransactionManager.closeAndUnregister(database)
                Mono.from(pool.disposeLater()).block(Duration.ofSeconds(10))
            }
        } finally {
            container.stop()
        }
    }
})

private fun startPostgres(): PostgreSQLContainer<*> {
    if (System.getProperty("api.version") == null) {
        System.setProperty("api.version", "1.41")
    }
    return PostgreSQLContainer(DockerImageName.parse("postgres:16-alpine"))
        .withDatabaseName("stress")
        .withUsername("stress")
        .withPassword("stress")
        .also { it.start() }
}

private fun newPool(container: PostgreSQLContainer<*>): ConnectionPool {
    val pgConfig = PostgresqlConnectionConfiguration.builder()
        .host(container.host)
        .port(container.firstMappedPort)
        .database(container.databaseName)
        .username(container.username)
        .password(container.password)
        .preparedStatementCacheQueries(0)
        .build()
    val factory = SlowBeginConnectionFactory(
        PostgresqlConnectionFactory(pgConfig),
        Duration.ofMillis(100),
    )
    return ConnectionPool(
        ConnectionPoolConfiguration.builder(factory)
            .name("exposed-leak-repro")
            .initialSize(1)
            .minIdle(0)
            .maxSize(POOL_MAX_SIZE)
            .maxAcquireTime(Duration.ofSeconds(10))
            .build(),
    )
}

private suspend fun seedSchema() {
    suspendTransaction {
        SchemaUtils.create(StressTable)
        repeat(SEED_ROWS) { i -> StressTable.insert { it[body] = "row-$i" } }
    }
}

/** Cancellation pressure so failures land in the acquire/begin window. */
private suspend fun runCancellationWorkload(
    stats: AttemptStats,
    transaction: suspend () -> Any?,
) = coroutineScope {
    val jobs = mutableListOf<Job>()
    val end = System.nanoTime() + WORKLOAD_SECONDS.seconds.inWholeNanoseconds
    while (System.nanoTime() < end) {
        repeat(FANOUT_PER_TICK) {
            jobs += launch {
                val result = withTimeoutOrNull(Random.nextLong(1, 200).milliseconds) {
                    runCatching { transaction() }
                        .onFailure { stats.recordFailure(it) }
                        .getOrNull()
                }
                if (result == null) {
                    stats.timeoutCancels.incrementAndGet()
                }
            }
            jobs += launch {
                val job = launch {
                    runCatching { transaction() }
                        .onFailure { stats.recordFailure(it) }
                }
                delay(Random.nextLong(1, 200).milliseconds)
                if (job.isActive) {
                    job.cancel()
                    stats.explicitCancels.incrementAndGet()
                }
                job.join()
            }
        }
        delay(TICK_MS.milliseconds)
    }
    jobs.joinAll()
}

private class SlowBeginConnectionFactory(
    private val delegate: ConnectionFactory,
    private val beginDelay: Duration,
) : ConnectionFactory {
    override fun create(): Publisher<out Connection> =
        Mono.from(delegate.create()).map { SlowBeginConnection(it, beginDelay) }

    override fun getMetadata(): ConnectionFactoryMetadata = delegate.metadata
}

private class SlowBeginConnection(
    private val delegate: Connection,
    private val beginDelay: Duration,
) : Connection by delegate {
    override fun beginTransaction(): Publisher<Void> =
        Mono.from(delegate.beginTransaction()).delayElement(beginDelay).then()

    override fun beginTransaction(definition: TransactionDefinition): Publisher<Void> =
        Mono.from(delegate.beginTransaction(definition)).delayElement(beginDelay).then()
}
