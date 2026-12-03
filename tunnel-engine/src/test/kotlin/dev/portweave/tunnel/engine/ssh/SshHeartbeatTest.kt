package dev.portweave.tunnel.engine.ssh

import dev.portweave.core.data.settings.PowerProfile
import dev.portweave.tunnel.engine.RuntimeWorkPolicy
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

@OptIn(ExperimentalCoroutinesApi::class)
class SshHeartbeatTest {
    @Test fun answeredQuietBeatsTeachTheCoordinatorAndKeepTheBackstopBehindTheReplyDeadline() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val transport = FakeTransport(answer = true)
        val job = launch { SshHeartbeat(transport, policy.heartbeat, 30_000L, policy.counters).run() }
        runCurrent()
        assertEquals(listOf(125_000), transport.backstops)
        advanceTimeBy(5 * 60_000L)
        runCurrent()
        assertEquals(4, transport.sent)
        assertFalse(transport.dead)
        assertEquals(155_000, transport.backstops.last())
        assertEquals(1L, policy.counters.snapshot()["heartbeatPromotions"])
        job.cancel()
    }

    @Test fun inboundTrafficSuppressesHeartbeatsAndSilenceResumesExactlyOneProbe() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val transport = FakeTransport(answer = true)
        val job = launch { SshHeartbeat(transport, policy.heartbeat, 30_000L, policy.counters).run() }
        runCurrent()
        repeat(20) {
            advanceTimeBy(30_000L)
            transport.receive()
            runCurrent()
        }
        assertEquals(0, transport.sent)
        assertTrue(policy.counters.snapshot().getValue("sshKeepAlivesSkipped") > 0)
        assertEquals(null, policy.counters.snapshot()["heartbeatPromotions"])
        // Silence deadline 660s is planned onto the 65s grid: 30s of the 55s gap, then the remainder.
        advanceTimeBy(89_999L)
        runCurrent()
        assertEquals(0, transport.sent)
        advanceTimeBy(1L)
        runCurrent()
        assertEquals(1, transport.sent)
        job.cancel()
    }

    @Test fun outboundTrafficCannotMaskAReceiveBlackholeOrLowerTheIdleCeiling() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val transport = FakeTransport(answer = false)
        val job = launch { SshHeartbeat(transport, policy.heartbeat, 30_000L, policy.counters).run() }
        runCurrent()
        repeat(10) {
            advanceTimeBy(10_000L)
            transport.sendTraffic()
            runCurrent()
        }
        assertTrue(transport.dead)
        assertEquals(1, transport.sent)
        assertEquals(1L, policy.counters.snapshot()["sshKeepAliveTimeouts"])
        assertEquals(null, policy.counters.snapshot()["heartbeatDemotions"])
        assertTrue(job.isCompleted)
    }

    @Test fun anUnansweredQuietBeatEndsTheSessionAndLowersTheCeiling() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val transport = FakeTransport(answer = false)
        val job = launch { SshHeartbeat(transport, policy.heartbeat, 30_000L, policy.counters).run() }
        runCurrent()
        advanceTimeBy(100_000L)
        runCurrent()
        assertTrue(transport.dead)
        assertEquals(1, transport.sent)
        assertEquals(1L, policy.counters.snapshot()["heartbeatDemotions"])
        assertTrue(job.isCompleted)
    }

    @Test fun activeOutboundTrafficWithRepliesDoesNotPromoteIdleIntervals() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val transport = FakeTransport(answer = true)
        val job = launch { SshHeartbeat(transport, policy.heartbeat, 30_000L, policy.counters).run() }
        runCurrent()
        repeat(60) {
            advanceTimeBy(10_000L)
            transport.sendTraffic()
            runCurrent()
        }
        assertEquals(9, transport.sent)
        assertEquals(null, policy.counters.snapshot()["heartbeatPromotions"])
        job.cancel()
    }

    @Test fun changingProfileWhileWaitingUpdatesTheBackstopAndDeadline() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime }).apply { visible.value = true }
        val transport = FakeTransport(answer = true)
        val job = launch { SshHeartbeat(transport, policy.heartbeat, 30_000L, policy.counters).run() }
        runCurrent()
        assertEquals(95_000, transport.backstops.last())
        advanceTimeBy(10_000L)
        policy.visible.value = false
        runCurrent()
        assertEquals(125_000, transport.backstops.last())
        advanceTimeBy(10_000L)
        policy.profile.value = PowerProfile.REALTIME
        runCurrent()
        assertEquals(95_000, transport.backstops.last())
        advanceTimeBy(10_000L)
        runCurrent()
        assertEquals(1, transport.sent)
        job.cancel()
    }

    @Test fun cancellationDoesNotDeclareAHealthySessionDeadAndRemovesActivityObservers() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val transport = FakeTransport(answer = false)
        val job = launch { SshHeartbeat(transport, policy.heartbeat, 30_000L, policy.counters).run() }
        runCurrent()
        advanceTimeBy(60_000L)
        runCurrent()
        job.cancel()
        runCurrent()
        assertFalse(transport.dead)
        assertEquals(null, policy.counters.snapshot()["sshKeepAliveTimeouts"])
        transport.receive()
        assertEquals(1, transport.observerInstalls)
        assertEquals(1, transport.observerRemovals)
    }

    @Test fun sendFailureEndsTheSessionInsteadOfSilentlyAbandoningItsHeartbeat() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val transport = FakeTransport(answer = false).apply { sendFailure = true }
        val job = launch { SshHeartbeat(transport, policy.heartbeat, 30_000L, policy.counters).run() }
        runCurrent()
        advanceTimeBy(70_000L)
        runCurrent()
        assertTrue(transport.dead)
        assertTrue(job.isCompleted)
    }

    private class FakeTransport(private val answer: Boolean) : SshKeepAliveTransport {
        var sent = 0
        var dead = false
        var sendFailure = false
        var observerInstalls = 0
        var observerRemovals = 0
        val backstops = mutableListOf<Int>()
        private var reads = 0L
        private var received: () -> Unit = {}
        private var written: () -> Unit = {}
        override val isConnected get() = !dead
        override fun observeActivity(onReceived: () -> Unit, onSent: () -> Unit) {
            if (observerInstalls == 0) observerInstalls++ else observerRemovals++
            received = onReceived
            written = onSent
        }
        fun receive() { reads++; received() }
        fun sendTraffic() { written() }
        override fun readMark() = reads
        override suspend fun awaitReadAfter(mark: Long, timeoutMillis: Long): Boolean {
            if (answer) {
                receive()
                return true
            }
            return withTimeoutOrNull(timeoutMillis) { CompletableDeferred<Unit>().await() } != null
        }
        override fun sendKeepAlive() {
            if (sendFailure) throw java.io.IOException("socket closed")
            sent++
            written()
        }
        override fun setBackstopIntervalMillis(intervalMillis: Int) { backstops += intervalMillis }
        override fun declareDead() { dead = true }
    }
}
