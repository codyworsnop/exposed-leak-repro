package com.figure.r2dbc.stress

import kotlinx.coroutines.Job
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

const val DEFAULT_WORKLOAD_DURATION_SECONDS = 10L
const val DEFAULT_SETTLE_DURATION_SECONDS = 10L
const val FULL_WORKLOAD_DURATION_SECONDS = 30L
const val FULL_SETTLE_DURATION_SECONDS = 30L
const val BUG_FANOUT_PER_TICK = 20
const val CONTROL_FANOUT_PER_TICK = 5
const val TICK_MS = 50L
const val POOL_MAX_SIZE = 3
const val SEED_ROWS = 2_000

val workloadDurationSeconds: Long
    get() = if (System.getProperty("stress.full") == "true") {
        FULL_WORKLOAD_DURATION_SECONDS
    } else {
        DEFAULT_WORKLOAD_DURATION_SECONDS
    }

val settleDurationSeconds: Long
    get() = if (System.getProperty("stress.full") == "true") {
        FULL_SETTLE_DURATION_SECONDS
    } else {
        DEFAULT_SETTLE_DURATION_SECONDS
    }

class WorkloadCounters {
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

data class StressScenarioResult(
    val report: LeakReport,
    val counters: WorkloadCounters,
    val snapshot: PoolSnapshotLogger,
)

suspend fun runCancellationStressScenario(
    harness: PoolHarness,
    label: String,
    fanoutPerTick: Int,
    transaction: suspend () -> Any?,
): StressScenarioResult {
    val snapshot = PoolSnapshotLogger(harness).also { it.start() }
    val counters = WorkloadCounters()

    try {
        runCancellationWorkload(counters, fanoutPerTick, transaction)
        delay(settleDurationSeconds.seconds)
    } finally {
        snapshot.stop()
    }

    val leakReport = report(harness, snapshot)
    counters.print(label)
    leakReport.printVerdict(label)
    return StressScenarioResult(leakReport, counters, snapshot)
}

suspend fun runCancellationWorkload(
    counters: WorkloadCounters,
    fanoutPerTick: Int,
    transaction: suspend () -> Any?,
) = coroutineScope {
    val jobs = mutableListOf<Job>()
    val end = System.nanoTime() + workloadDurationSeconds.seconds.inWholeNanoseconds
    while (System.nanoTime() < end) {
        repeat(fanoutPerTick) {
            jobs += launch {
                val timeoutMs = Random.nextLong(1, 200)
                runCatching {
                    val result = withTimeoutOrNull(timeoutMs.milliseconds) { transaction() }
                    if (result == null) counters.timeoutCancels.incrementAndGet()
                    else counters.succeeded.incrementAndGet()
                }.onFailure { counters.failures.incrementAndGet() }
            }
            jobs += launch {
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
                job.join()
            }
        }
        delay(TICK_MS.milliseconds)
    }
    jobs.joinAll()
}
