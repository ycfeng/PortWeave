package dev.portweave.tunnel.engine

import dev.portweave.core.data.settings.PowerProfile
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

@OptIn(ExperimentalCoroutinesApi::class)
class HeartbeatCoordinatorTest {
    @Test fun visibleOrRealtimeKeepsTheConfiguredInterval() {
        val policy = RuntimeWorkPolicy().apply { visible.value = true }
        assertEquals(30_000L, policy.heartbeat.intervalMillis(30_000L))
        policy.visible.value = false
        policy.profile.value = PowerProfile.REALTIME
        assertEquals(30_000L, policy.heartbeat.intervalMillis(30_000L))
        policy.profile.value = PowerProfile.BALANCED
        assertEquals(60_000L, policy.heartbeat.intervalMillis(30_000L))
        assertEquals(300_000L, policy.heartbeat.intervalMillis(300_000L))
    }

    @Test fun completeQuietRoundsPromoteAndAFailedRoundCapsOnlyThatNetwork() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime }).apply { networkKey.value = 1L }
        val connection = policy.heartbeat.newConnection()
        repeat(4) { answer(connection) }
        assertEquals(90_000L, policy.heartbeat.intervalMillis(30_000L))
        repeat(4) { answer(connection) }
        assertEquals(120_000L, policy.heartbeat.intervalMillis(30_000L))
        val failed = connection.awaitProbe(30_000L)
        connection.onSent()
        connection.onResult(failed, answered = false)
        assertEquals(90_000L, policy.heartbeat.intervalMillis(30_000L))
        repeat(8) { answer(connection) }
        assertEquals(90_000L, policy.heartbeat.intervalMillis(30_000L))
        assertEquals(1L, policy.counters.snapshot()["heartbeatDemotions"])
        policy.networkKey.value = 2L
        assertEquals(60_000L, policy.heartbeat.intervalMillis(30_000L))
        policy.networkKey.value = 1L
        assertEquals(90_000L, policy.heartbeat.intervalMillis(30_000L))
    }

    @Test fun visibleResultsTeachNothingAndSaverNeedsTwoQuietRounds() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime }).apply { visible.value = true }
        val connection = policy.heartbeat.newConnection()
        repeat(4) { answer(connection) }
        policy.visible.value = false
        assertEquals(60_000L, policy.heartbeat.intervalMillis(30_000L))
        val saver = RuntimeWorkPolicy(heartbeatClock = { currentTime }).apply { profile.value = PowerProfile.SAVER }
        val saverConnection = saver.heartbeat.newConnection()
        assertEquals(90_000L, saver.heartbeat.intervalMillis(30_000L))
        repeat(2) { answer(saverConnection) }
        assertEquals(120_000L, saver.heartbeat.intervalMillis(30_000L))
    }

    @Test fun alignmentNeverSendsBeforeTheFullSilenceInterval() = runTest {
        advanceTimeBy(10_500L)
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val pending = async { policy.heartbeat.newConnection().awaitProbe(30_000L) }
        runCurrent()
        // Silence deadline is 70.5s; the background walk moves it at most 30s toward the 60s grid.
        advanceTimeBy(89_999L)
        runCurrent()
        assertFalse(pending.isCompleted)
        advanceTimeBy(1L)
        runCurrent()
        assertTrue(pending.isCompleted)
        assertEquals(100_500L, currentTime)
        assertTrue(currentTime - 70_500L <= HeartbeatCoordinator.MaximumAlignmentMillis)
        pending.await()
    }

    @Test fun connectionsWithDifferentPhasesConvergeOnTheSameBeatGrid() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val beats = mutableListOf<Pair<Long, Int>>()
        fun run(connection: HeartbeatCoordinator.Connection, id: Int) = launch {
            repeat(6) {
                val probe = connection.awaitProbe(30_000L)
                connection.onSent()
                connection.onReceived()
                connection.onResult(probe, answered = true)
                beats += currentTime to id
            }
        }
        val first = run(policy.heartbeat.newConnection(), 0)
        advanceTimeBy(7_000L)
        val second = run(policy.heartbeat.newConnection(), 1)
        advanceUntilIdle()
        first.join()
        second.join()

        val firstBeats = beats.filter { it.second == 0 }.map { it.first }
        val secondBeats = beats.filter { it.second == 1 }.map { it.first }
        // The late starter begins off the 60s grid and has to walk onto it.
        assertEquals(97_000L, secondBeats.first())
        // After a few rounds both land on the same grid points, one radio window per round.
        assertEquals(listOf(380_000L, 475_000L), firstBeats.takeLast(2))
        assertEquals(listOf(380_000L, 475_000L), secondBeats.filter { it in 380_000L..475_000L })
    }

    @Test fun becomingVisibleRecomputesTheDeadlineWithoutSendingAnotherImmediateProbe() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val connection = policy.heartbeat.newConnection()
        val first = async { connection.awaitProbe(30_000L) }
        runCurrent()
        advanceTimeBy(35_000L)
        policy.visible.value = true
        runCurrent()
        assertTrue(first.isCompleted)
        connection.onSent()
        connection.onReceived()
        connection.onResult(first.await(), true)
        val next = async { connection.awaitProbe(30_000L) }
        runCurrent()
        assertFalse(next.isCompleted)
        advanceTimeBy(30_000L)
        runCurrent()
        assertTrue(next.isCompleted)
        next.await()
    }

    @Test fun simultaneousConnectionsAndDuplicateResultsCountAsOneQuietRound() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val connections = List(8) { policy.heartbeat.newConnection() }
        repeat(4) { round ->
            val probes = connections.map { connection -> async { connection.awaitProbe(30_000L) } }
            probes.forEachIndexed { index, pending ->
                val probe = pending.await()
                connections[index].onSent()
                connections[index].onReceived()
                connections[index].onResult(probe, true)
                connections[index].onResult(probe, true)
            }
            assertEquals(if (round == 3) 90_000L else 60_000L, policy.heartbeat.intervalMillis(30_000L))
        }
        assertEquals(1L, policy.counters.snapshot()["heartbeatPromotions"])
    }

    @Test fun aSlowerFailureFromTheSameRoundConstrainsAnotherConnectionsPromotion() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val first = policy.heartbeat.newConnection()
        repeat(3) { answer(first) }
        val second = policy.heartbeat.newConnection()
        val successful = async { first.awaitProbe(30_000L) }
        val failed = async { second.awaitProbe(30_000L) }
        runCurrent()
        advanceTimeBy(60_000L)
        runCurrent()
        first.onReceived()
        first.onResult(successful.await(), true)
        assertEquals(90_000L, policy.heartbeat.intervalMillis(30_000L))
        second.onResult(failed.await(), false)
        assertEquals(60_000L, policy.heartbeat.intervalMillis(30_000L))
        assertEquals(1L, policy.counters.snapshot()["heartbeatDemotions"])
    }

    @Test fun aResponseFromBeforeANetworkRoundTripCannotPromoteTheCurrentNetwork() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime }).apply { networkKey.value = 1L }
        val connection = policy.heartbeat.newConnection()
        repeat(3) { answer(connection) }
        val oldProbe = connection.awaitProbe(30_000L)
        policy.networkKey.value = 2L
        policy.onNetworkChanged()
        policy.networkKey.value = 1L
        policy.onNetworkChanged()
        connection.onReceived()
        connection.onResult(oldProbe, true)
        assertEquals(60_000L, policy.heartbeat.intervalMillis(30_000L))
        assertEquals(null, policy.counters.snapshot()["heartbeatPromotions"])
    }

    @Test fun outboundTrafficStillNeedsAProbeButItsTimeoutCannotTeachAnIdleCeiling() = runTest {
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime })
        val connection = policy.heartbeat.newConnection()
        val pending = async { connection.awaitProbe(30_000L) }
        runCurrent()
        advanceTimeBy(59_000L)
        connection.onSent()
        // The 60s silence deadline is planned onto the 65s grid (60s interval + 5s padding).
        advanceTimeBy(5_999L)
        runCurrent()
        assertFalse(pending.isCompleted)
        advanceTimeBy(1L)
        runCurrent()
        assertTrue(pending.isCompleted)
        connection.onResult(pending.await(), false)
        assertEquals(null, policy.counters.snapshot()["heartbeatDemotions"])
        connection.onReceived()
        repeat(4) { answer(connection) }
        assertEquals(90_000L, policy.heartbeat.intervalMillis(30_000L))
    }

    @Test fun aLateWakeDoesNotSendCatchupBeatsOrLearnFromItsTimeout() = runTest {
        var suspendedFor = 0L
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime + suspendedFor })
        val connection = policy.heartbeat.newConnection()
        val pending = async { connection.awaitProbe(30_000L) }
        runCurrent()
        suspendedFor = 600_000L
        advanceTimeBy(60_000L)
        runCurrent()
        connection.onResult(pending.await(), false)
        assertEquals(null, policy.counters.snapshot()["heartbeatDemotions"])
        connection.onReceived()
        repeat(4) { answer(connection) }
        assertEquals(90_000L, policy.heartbeat.intervalMillis(30_000L))
    }

    @Test fun anAnsweredProbeAfterADeviceSleepStillPromotes() = runTest {
        var suspendedFor = 0L
        val policy = RuntimeWorkPolicy(heartbeatClock = { currentTime + suspendedFor })
        val connection = policy.heartbeat.newConnection()
        repeat(3) { answer(connection) }
        val pending = async { connection.awaitProbe(30_000L) }
        runCurrent()
        suspendedFor = 90_000L
        advanceTimeBy(60_000L)
        runCurrent()
        connection.onResult(pending.await(), answered = true)
        assertEquals(1L, policy.counters.snapshot()["heartbeatLateSamples"])
        assertEquals(90_000L, policy.heartbeat.intervalMillis(30_000L))
        assertEquals(null, policy.counters.snapshot()["heartbeatDemotions"])
    }

    private suspend fun answer(connection: HeartbeatCoordinator.Connection) {
        val probe = connection.awaitProbe(30_000L)
        connection.onSent()
        connection.onReceived()
        connection.onResult(probe, answered = true)
    }
}
