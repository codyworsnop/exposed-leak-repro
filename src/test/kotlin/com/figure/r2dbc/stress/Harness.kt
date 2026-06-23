package com.figure.r2dbc.stress

import io.r2dbc.pool.ConnectionPool
import io.r2dbc.pool.ConnectionPoolConfiguration
import io.r2dbc.pool.PoolMetrics
import io.r2dbc.postgresql.PostgresqlConnectionConfiguration
import io.r2dbc.postgresql.PostgresqlConnectionFactory
import io.r2dbc.spi.Connection
import io.r2dbc.spi.ConnectionFactory
import io.r2dbc.spi.ConnectionFactoryMetadata
import io.r2dbc.spi.TransactionDefinition
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.reactor.awaitSingleOrNull
import kotlinx.coroutines.withContext
import mu.KotlinLogging
import org.reactivestreams.Publisher
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration.Companion.milliseconds

private val poolLog = KotlinLogging.logger("R2dbcPoolSnapshot")

/* ----------------------------- Testcontainers ---------------------------- */

private val POSTGRES_IMAGE = DockerImageName.parse("postgres:16-alpine")

/**
 * docker-java 3.4.x ships with API version 1.32, which OrbStack rejects.
 * 1.41 is accepted by Docker Desktop, OrbStack, colima, and Lima. Set as a
 * system property before testcontainers initializes its DockerClientFactory.
 */
private val dockerApiVersionConfigured: Unit = run {
    if (System.getProperty("api.version") == null) {
        System.setProperty("api.version", "1.41")
    }
}

fun startPostgres(): PostgreSQLContainer<*> {
    @Suppress("UNUSED_EXPRESSION") dockerApiVersionConfigured
    return PostgreSQLContainer(POSTGRES_IMAGE)
        .withDatabaseName("stress")
        .withUsername("stress")
        .withPassword("stress")
        .also { it.start() }
}

/* -------------------------------- PoolHarness ---------------------------- */

/**
 * Builds a [ConnectionPool] against a testcontainers Postgres. Each test gets
 * its own harness so they don't share state.
 *
 * @param connectionFactoryWrapper  Optional wrapper around the raw
 *   PostgresqlConnectionFactory. Used by tests to inject [SlowBeginConnectionFactory]
 *   so the begin-transaction window is wide enough for cancellation to land in.
 */
class PoolHarness(
    val container: PostgreSQLContainer<*>,
    maxSize: Int = 10,
    connectionFactoryWrapper: ((ConnectionFactory) -> ConnectionFactory)? = null,
) : AutoCloseable {

    val pool: ConnectionPool

    init {
        val pgConfig = PostgresqlConnectionConfiguration.builder()
            .host(container.host)
            .port(container.firstMappedPort)
            .database(container.databaseName)
            .username(container.username)
            .password(container.password)
            .preparedStatementCacheQueries(0)
            .build()

        val rawFactory: ConnectionFactory = PostgresqlConnectionFactory(pgConfig)
        val factory: ConnectionFactory = connectionFactoryWrapper?.invoke(rawFactory) ?: rawFactory

        val poolConfig = ConnectionPoolConfiguration.builder(factory)
            .name("exposed-r2dbc-leak-repro")
            .initialSize(1)
            .minIdle(0)
            .maxSize(maxSize)
            .maxIdleTime(Duration.ofMinutes(10))
            .maxLifeTime(Duration.ofMinutes(60))
            .maxCreateConnectionTime(Duration.ofSeconds(10))
            .maxAcquireTime(Duration.ofSeconds(10))
            .customizer { it.maxPendingAcquire(50) }
            .backgroundEvictionInterval(Duration.ofMinutes(1))
            .build()

        pool = ConnectionPool(poolConfig)
    }

    fun metrics(): PoolMetrics? = pool.metrics.orElse(null)

    /** `allocated - acquired - idle`. Usually 0 even when connections are stuck in [PoolMetrics.acquiredSize]. */
    fun ghost(): Int = metrics()?.let { it.allocatedSize() - it.acquiredSize() - it.idleSize() } ?: 0

    /**
     * Acquire → run block → release. Release runs inside [NonCancellable] so a
     * cancelled caller still drains the close path — without this guard the
     * harness itself would leak under cancellation and we couldn't trust any
     * leak signal we measured.
     */
    suspend fun <T> withConnection(block: suspend (Connection) -> T): T {
        val conn = Mono.from(pool.create()).awaitSingle()
        try {
            return block(conn)
        } finally {
            withContext(NonCancellable) {
                Mono.from(conn.close()).awaitSingleOrNull()
            }
        }
    }

    override fun close() {
        runCatching { Mono.from(pool.disposeLater()).block(Duration.ofSeconds(10)) }
    }
}

/* --------------------------- PoolSnapshotLogger -------------------------- */

/**
 * Logs pool metrics once per second. For this bug, **`acquired` stuck above 0 after
 * settle** is the primary leak signal — not `ghost`, which stays 0 when all
 * allocated connections are counted as acquired (e.g. allocated=3, acquired=3, idle=0).
 */
class PoolSnapshotLogger(
    private val harness: PoolHarness,
    private val intervalMs: Long = 1_000,
) {
    val ghostSamples: MutableList<Int> = mutableListOf()
    val acquiredSamples: MutableList<Int> = mutableListOf()
    val maxGhost = AtomicInteger(0)
    val maxAcquired = AtomicInteger(0)

    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private var job: Job? = null

    fun start() {
        job = scope.launch {
            while (isActive) {
                delay(intervalMs.milliseconds)
                logTick()
            }
        }
    }

    fun stop() = scope.cancel("test teardown")

    private fun logTick() {
        val m = harness.metrics() ?: return
        val ghost = m.allocatedSize() - m.acquiredSize() - m.idleSize()
        val acquired = m.acquiredSize()
        synchronized(ghostSamples) { ghostSamples.add(ghost) }
        synchronized(acquiredSamples) { acquiredSamples.add(acquired) }
        if (ghost > maxGhost.get()) maxGhost.set(ghost)
        if (acquired > maxAcquired.get()) maxAcquired.set(acquired)
        poolLog.info {
            "pool allocated=${m.allocatedSize()} acquired=$acquired " +
                "idle=${m.idleSize()} ghost=$ghost pending=${m.pendingAcquireSize()} " +
                "max=${m.maxAllocatedSize}"
        }
    }
}

/* ----------------------- SlowBeginConnectionFactory ---------------------- */

/**
 * Wraps each acquired Connection so `beginTransaction()` sleeps for
 * [beginDelay] before completing.
 *
 * On a warm pool against testcontainers loopback the natural begin-transaction
 * gap is ~1–2ms — too narrow for cancellation timing to reliably hit it. A
 * 100ms widening turns a statistically-rare race into one that fires on most
 * cancelled attempts. In production this gap is widened for free by SCRAM
 * auth latency across cloud SQL proxies, which is why the bug shows up under
 * real workloads even though loopback tests miss it.
 */
class SlowBeginConnectionFactory(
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

/* ------------------------------ LeakReport ------------------------------- */

/**
 * Captured pool state after a test's workload and settle window have run.
 *
 * Primary leak signal for the Exposed begin-window bug: [finalAcquired] > 0 after settle.
 * [finalGhost] can remain 0 because leaked connections stay in the acquired bucket.
 */
data class LeakReport(
    val finalAllocated: Int,
    val finalAcquired: Int,
    val finalIdle: Int,
    val finalGhost: Int,
    val maxGhost: Int,
    val sustainedGhostWindows: Int,
    val ghostSamples: List<Int>,
) {
    val leakSignals: List<String> = buildList {
        if (finalGhost > 0) add("ghost=$finalGhost")
        if (finalAcquired > 0) add("acquired=$finalAcquired")
        if (sustainedGhostWindows > 5) add("sustained-ghost-windows=$sustainedGhostWindows")
    }
}

/** Build a [LeakReport] from the current pool + snapshot state. */
fun report(harness: PoolHarness, snapshot: PoolSnapshotLogger): LeakReport {
    val m = harness.metrics()
    val samples = synchronized(snapshot.ghostSamples) { snapshot.ghostSamples.toList() }
    val sustained = samples.windowed(10).count { window -> window.all { it > 0 } }
    return LeakReport(
        finalAllocated = m?.allocatedSize() ?: -1,
        finalAcquired = m?.acquiredSize() ?: -1,
        finalIdle = m?.idleSize() ?: -1,
        finalGhost = harness.ghost(),
        maxGhost = snapshot.maxGhost.get(),
        sustainedGhostWindows = sustained,
        ghostSamples = samples,
    )
}

/** Pretty-print a labeled test outcome. */
fun LeakReport.printVerdict(testName: String) {
    println("---")
    println("$testName:")
    println("  Final allocated:           $finalAllocated")
    println("  Final acquired:            $finalAcquired  (expect 0 after settle)")
    println("  Final idle:                $finalIdle  (expect = allocated after settle)")
    println("  Max ghost observed:        $maxGhost")
    println("  Final ghost:               $finalGhost")
    println("  Sustained ghost>0 windows: $sustainedGhostWindows")
    println("  Samples (1s each):         $ghostSamples")
    if (leakSignals.isEmpty()) {
        println("  VERDICT: pool reconciled")
    } else {
        println("  VERDICT: leak fired — signals: ${leakSignals.joinToString(", ")}")
    }
    println("---")
}

/* -------------------------- SlowBegin convenience ------------------------ */

/** Convenience: the standard 100ms-begin-window wrapper used by every cancellation test. */
val SLOW_BEGIN_100MS: (ConnectionFactory) -> ConnectionFactory = { raw ->
    SlowBeginConnectionFactory(raw, Duration.ofMillis(100))
}
