package dev.portweave.tunnel.engine.stcp

import dev.portweave.core.data.settings.PowerProfile
import dev.portweave.core.model.StandbyPolicy
import dev.portweave.core.model.TunnelConfig
import dev.portweave.core.model.TunnelKind
import dev.portweave.core.model.TunnelSpec
import dev.portweave.tunnel.engine.BackendHandle
import dev.portweave.tunnel.engine.LocalEndpoint
import dev.portweave.tunnel.engine.RecoveringBackendHandle
import dev.portweave.tunnel.engine.RuntimeWorkPolicy
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test

class StandbyStcpHandleTest {
    @Test fun parkingKeepsThePublicPortAndConcurrentClientsShareOneResume() = runBlocking {
        val policy = policy()
        val remotes = mutableListOf<EchoRemote>()
        val handle = StandbyStcpHandle.start(config(), policy) { port -> EchoRemote(port).also { remotes += it } }
        try {
            withTimeout(5_000L) { handle.standby.first { it } }
            assertTrue(remotes.single().stopped)
            assertTrue(handle.isConnected)
            assertTrue((handle as RecoveringBackendHandle).availability.value.ready)
            assertTrue(handle.reconnectTransport())
            delay(200L)
            assertEquals(1, remotes.size)
            assertThrows(java.net.BindException::class.java) { ServerSocket(handle.localEndpoint.port).close() }
            (1..8).map { value -> async(Dispatchers.IO) {
                Socket("127.0.0.1", handle.localEndpoint.port).use { socket ->
                    socket.soTimeout = 5_000
                    socket.getOutputStream().write(value)
                    assertEquals(value, socket.getInputStream().read())
                    socket.shutdownOutput()
                    assertEquals(-1, socket.getInputStream().read())
                }
            } }.awaitAll()
            assertEquals(2, remotes.size)
            assertEquals(1L, policy.counters.snapshot()["stcpStandbyResumes"])
            withTimeout(5_000L) { handle.standby.first { it } }
            assertTrue(remotes.all { it.stopped })
        } finally { handle.stop() }
    }

    @Test fun anIdleOpenClientAndADependencyLeaseBothPreventParking() = runBlocking<Unit> {
        val policy = policy()
        val handle = StandbyStcpHandle.start(config(), policy) { EchoRemote(it) }
        try {
            handle.setDependencyInUse(true)
            Socket("127.0.0.1", handle.localEndpoint.port).use { socket ->
                socket.soTimeout = 5_000
                socket.getOutputStream().write(42)
                assertEquals(42, socket.getInputStream().read())
                handle.setDependencyInUse(false)
                delay(350L)
                assertFalse(handle.standby.value)
                assertEquals(1, handle.metrics.value.activeConnections)
                handle.setDependencyInUse(true)
            }
            delay(350L)
            assertFalse(handle.standby.value)
            handle.setDependencyInUse(false)
            withTimeout(5_000L) { handle.standby.first { it } }
        } finally { handle.stop() }
    }

    @Test fun failedParkingCleanupReportsLossInsteadOfLeavingAHealthyLookingHandle() = runBlocking {
        val handle = StandbyStcpHandle.start(config(), policy()) { port ->
            val echo = EchoRemote(port)
            object : BackendHandle by echo {
                override suspend fun stop() { echo.stop(); throw java.io.IOException("cleanup failed") }
            }
        }
        try {
            withTimeout(5_000L) { handle.awaitConnectionLost() }
            assertFalse(handle.isConnected)
            assertNotNull(handle.failure)
            assertFalse(handle.standby.value)
        } finally { handle.stop() }
    }

    @Test fun perMappingOverridesWorkWithoutChangingTheGlobalProfile() = runBlocking {
        for ((setting, profile, parks) in listOf(
            Triple(StandbyPolicy.FOLLOW_GLOBAL, PowerProfile.BALANCED, false),
            Triple(StandbyPolicy.IDLE_STANDBY, PowerProfile.BALANCED, true),
            Triple(StandbyPolicy.KEEP_CONNECTED, PowerProfile.SAVER, false),
        )) {
            val policy = policy().apply { this.profile.value = profile }
            val handle = StandbyStcpHandle.start(config().copy(standbyPolicy = setting), policy) { EchoRemote(it) }
            try {
                if (parks) withTimeout(5_000L) { handle.standby.first { it } } else delay(300L)
                assertEquals(parks, handle.standby.value)
                assertEquals(profile, policy.profile.value)
            } finally { handle.stop() }
        }
    }

    @Test fun stoppingDuringLoginCancelsTheResumeAndReleasesTheListener() = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val cancelled = CompletableDeferred<Unit>()
        var starts = 0
        val handle = StandbyStcpHandle.start(config(), policy()) { port ->
            if (++starts > 1) {
                entered.complete(Unit)
                try { awaitCancellation() } finally { cancelled.complete(Unit) }
            }
            EchoRemote(port)
        }
        val port = handle.localEndpoint.port
        try {
            withTimeout(5_000L) { handle.standby.first { it } }
            Socket("127.0.0.1", port).use { socket ->
                socket.soTimeout = 5_000
                socket.getOutputStream().write(1)
                withTimeout(5_000L) { entered.await() }
                withTimeout(5_000L) { handle.stop() }
                assertEquals(0, handle.metrics.value.activeConnections)
                withTimeout(5_000L) { cancelled.await() }
                assertEquals(-1, socket.getInputStream().read())
            }
            ServerSocket(port, 1, InetAddress.getLoopbackAddress()).use { }
            assertFalse(handle.isConnected)
        } finally { handle.stop() }
    }

    @Test fun aResumeTimeoutEndsTheHandleInsteadOfRestartingTheControlOnATimer() = runBlocking {
        val starts = AtomicInteger()
        val cancelled = CompletableDeferred<Unit>()
        val policy = policy()
        val handle = StandbyStcpHandle.start(config(), policy) { port ->
            if (starts.incrementAndGet() > 1) {
                try { awaitCancellation() } finally { cancelled.complete(Unit) }
            }
            EchoRemote(port)
        }
        try {
            withTimeout(5_000L) { handle.standby.first { it } }
            Socket("127.0.0.1", handle.localEndpoint.port).use { socket ->
                withTimeout(6_000L) { handle.awaitConnectionLost() }
                assertFalse(handle.isConnected)
                assertNotNull(handle.failure)
                assertTrue(cancelled.isCompleted)
            }
            delay(200L)
            assertEquals(2, starts.get())
            assertEquals(1L, policy.counters.snapshot()["stcpStandbyResumeFailures"])
        } finally { handle.stop() }
    }

    private fun policy() = RuntimeWorkPolicy().apply {
        profile.value = PowerProfile.SAVER
        standbyAfterIdleMillis = 100L
    }

    private fun config() = TunnelConfig.empty(TunnelKind.STCP, "standby", ServerSocket(0).use { it.localPort })
        .copy(spec = TunnelSpec.Stcp(connectTimeoutSeconds = 1))
}

internal class EchoRemote(port: Int) : BackendHandle {
    private val listener = ServerSocket(port, 32, InetAddress.getLoopbackAddress())
    private val sockets = ConcurrentHashMap.newKeySet<Socket>()
    private val lost = CompletableDeferred<Unit>()
    @Volatile var stopped = false
        private set
    override val kind = TunnelKind.STCP
    override val localEndpoint = LocalEndpoint("127.0.0.1", listener.localPort)
    override val isConnected get() = !stopped
    init {
        thread(isDaemon = true) {
            while (!stopped) {
                val socket = runCatching { listener.accept() }.getOrNull() ?: break
                sockets += socket
                thread(isDaemon = true) {
                    socket.use {
                        runCatching {
                            val bytes = ByteArray(1024)
                            while (true) {
                                val count = it.getInputStream().read(bytes)
                                if (count < 0) break
                                it.getOutputStream().write(bytes, 0, count)
                            }
                        }
                    }
                    sockets.remove(socket)
                }
            }
        }
    }
    override suspend fun awaitConnectionLost() { lost.await() }
    override suspend fun stop() {
        stopped = true
        listener.close()
        sockets.forEach { runCatching { it.close() } }
        lost.complete(Unit)
    }
}
