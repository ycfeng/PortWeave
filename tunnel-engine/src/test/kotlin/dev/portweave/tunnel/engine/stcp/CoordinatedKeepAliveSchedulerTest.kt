package dev.portweave.tunnel.engine.stcp

import dev.portweave.tunnel.engine.RuntimeWorkPolicy
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotSame
import org.junit.Assert.assertTrue
import org.junit.Test

@OptIn(ExperimentalCoroutinesApi::class)
class CoordinatedKeepAliveSchedulerTest {
    @Test fun eachPhysicalTransportOwnsItsActivityAndPendingProbe() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val root = CoordinatedKeepAliveScheduler(policy)
        val active = root.forTransport()
        val silent = root.forTransport()
        assertNotSame(active, silent)
        val activeWait = async { active.awaitNextKeepAlive(30_000L) }
        val silentWait = async { silent.awaitNextKeepAlive(30_000L) }
        runCurrent()
        repeat(4) {
            advanceTimeBy(15_000L)
            active.onReceived()
            runCurrent()
        }
        assertTrue(silentWait.isCompleted)
        assertFalse(activeWait.isCompleted)
        silent.onSent()
        silent.onKeepAliveSent()
        silent.onKeepAliveResult(false)
        assertEquals(1L, policy.counters.snapshot()["stcpKeepAlivesSent"])
        assertEquals(1L, policy.counters.snapshot()["stcpKeepAliveTimeouts"])
        assertTrue(policy.counters.snapshot().getValue("stcpKeepAlivesSkipped") > 0)
        activeWait.cancel()
        silentWait.await()
    }

    @Test fun outboundTrafficStillProbesButCannotPromoteTheIdleLadder() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val scheduler = CoordinatedKeepAliveScheduler(policy).forTransport()
        repeat(5) {
            val wait = async { scheduler.awaitNextKeepAlive(30_000L) }
            runCurrent()
            advanceTimeBy(59_000L)
            scheduler.onSent()
            advanceTimeBy(1_000L)
            runCurrent()
            assertTrue(wait.isCompleted)
            wait.await()
            scheduler.onSent()
            scheduler.onKeepAliveSent()
            scheduler.onReceived()
            scheduler.onKeepAliveResult(true)
        }
        assertEquals(5L, policy.counters.snapshot()["stcpKeepAlivesAnswered"])
        assertEquals(null, policy.counters.snapshot()["heartbeatPromotions"])
    }

    @Test fun aReplacementTransportDoesNotReuseTheOldConnectionsSilenceOrResult() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val root = CoordinatedKeepAliveScheduler(policy)
        val previous = root.forTransport()
        val oldWait = async { previous.awaitNextKeepAlive(30_000L) }
        runCurrent()
        advanceTimeBy(60_000L)
        runCurrent()
        oldWait.await()
        val replacement = root.forTransport()
        val freshWait = async { replacement.awaitNextKeepAlive(30_000L) }
        runCurrent()
        assertFalse(freshWait.isCompleted)
        replacement.onKeepAliveResult(true)
        assertEquals(null, policy.counters.snapshot()["heartbeatPromotions"])
        freshWait.cancel()
    }
}
