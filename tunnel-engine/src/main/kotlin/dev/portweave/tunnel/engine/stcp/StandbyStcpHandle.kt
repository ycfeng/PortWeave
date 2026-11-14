package dev.portweave.tunnel.engine.stcp

import dev.portweave.core.model.TunnelConfig
import dev.portweave.core.model.TunnelKind
import dev.portweave.core.model.TunnelSpec
import dev.portweave.tunnel.engine.BackendAvailability
import dev.portweave.tunnel.engine.BackendCapabilities
import dev.portweave.tunnel.engine.BackendHandle
import dev.portweave.tunnel.engine.BackendMetrics
import dev.portweave.tunnel.engine.LocalEndpoint
import dev.portweave.tunnel.engine.RecoveringBackendHandle
import dev.portweave.tunnel.engine.RuntimeWorkPolicy
import dev.portweave.tunnel.engine.TunnelError
import dev.portweave.tunnel.engine.TunnelErrorCode
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout

/**
 * Owns the stable user-facing listener. Each remote handle owns one visitor/control session on a private loopback
 * port. All accepted clients, including those waiting for login, pin that session. No timer reopens a parked one.
 */
internal class StandbyStcpHandle private constructor(
    private val config: TunnelConfig,
    private val policy: RuntimeWorkPolicy,
    private val openRemote: suspend (Int) -> BackendHandle,
) : BackendHandle, RecoveringBackendHandle {
    private val stopped = AtomicBoolean(false)
    private val lost = CompletableDeferred<Unit>()
    private val stateLock = Any()
    private val remoteLock = Mutex()
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO.limitedParallelism(68))
    private val server = ServerSocket()
    private val clients = ConcurrentHashMap.newKeySet<Socket>()
    private val upstreams = ConcurrentHashMap.newKeySet<Socket>()
    private val dependencyInUse = MutableStateFlow(false)
    private val mutableStandby = MutableStateFlow(false)
    private val mutableMetrics = MutableStateFlow(BackendMetrics(activeConnections = 0, peakConnections = 0))
    private val mutableAvailability = MutableStateFlow(BackendAvailability(epoch = 1))
    @Volatile private var remote: BackendHandle? = null
    private var remoteJobs = emptyList<Job>()
    @Volatile override var failure: TunnelError? = null
        private set
    override val kind = TunnelKind.STCP
    override val isConnected get() = !stopped.get() && !lost.isCompleted
    override val capabilities = BackendCapabilities(activeConnectionCount = true, handshakeLatency = true)
    override val metrics = mutableMetrics.asStateFlow()
    override val standby = mutableStandby.asStateFlow()
    override val availability = mutableAvailability.asStateFlow()
    override val localEndpoint get() = LocalEndpoint("127.0.0.1", server.localPort)

    override fun setDependencyInUse(inUse: Boolean) { dependencyInUse.value = inUse }
    override suspend fun awaitConnectionLost() { lost.await() }

    private fun install(handle: BackendHandle) {
        check(isConnected)
        remote = handle
        mutableMetrics.value = mutableMetrics.value.copy(handshakeLatencyMillis = handle.metrics.value.handshakeLatencyMillis)
        remoteJobs = listOfNotNull(
            scope.launch {
                try {
                    handle.awaitConnectionLost()
                    synchronized(stateLock) { if (remote === handle) fail(handle.failure) }
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (_: Exception) {
                    synchronized(stateLock) { if (remote === handle) fail(handle.failure) }
                }
            },
            (handle as? RecoveringBackendHandle)?.let { recovering ->
                scope.launch {
                    var previousEpoch = recovering.availability.value.epoch
                    recovering.availability.collect { status ->
                        synchronized(stateLock) {
                            if (remote === handle && isConnected) {
                                val epoch = mutableAvailability.value.epoch + if (previousEpoch != status.epoch) 1 else 0
                                previousEpoch = status.epoch
                                mutableAvailability.value = status.copy(epoch = epoch)
                            }
                        }
                    }
                }
            },
        )
        mutableStandby.value = false
        mutableAvailability.value = mutableAvailability.value.copy(ready = true, terminal = false)
    }

    private fun fail(error: TunnelError?) = synchronized(stateLock) {
        if (stopped.get()) return@synchronized
        failure = error ?: TunnelError(TunnelErrorCode.STCP_VISITOR_FAILED, true, "stcp_session_changed")
        mutableAvailability.value = mutableAvailability.value.copy(ready = false, terminal = true)
        lost.complete(Unit)
        runCatching { server.close() }
        (clients.toList() + upstreams.toList()).forEach { runCatching { it.close() } }
        clients.clear()
        upstreams.clear()
        publishClientCount()
    }

    private fun launchBackgroundWork() {
        scope.launch {
            combine(policy.profile, policy.visible, metrics, standby, dependencyInUse) { _, _, stats, parked, required ->
                policy.allowsStandby(config.standbyPolicy) && stats.activeConnections == 0 && !parked && !required && isConnected
            }.distinctUntilChanged().collectLatest { idle ->
                if (idle) {
                    delay(policy.standbyAfterIdleMillis)
                    remoteLock.withLock {
                        val retiring = synchronized(stateLock) {
                            if (!isConnected || clients.isNotEmpty() || dependencyInUse.value || !policy.allowsStandby(config.standbyPolicy)) null
                            else remote.also { remote = null }
                        }
                        if (retiring != null) {
                            remoteJobs.forEach { it.cancel() }
                            // Closing finishes before the parked state is published and before a new login starts.
                            withContext(NonCancellable) {
                                try { retiring.stop() } catch (_: Exception) {
                                    fail(retiring.failure)
                                    return@withContext
                                }
                                if (isConnected) {
                                    mutableStandby.value = true
                                    policy.counters.increment("stcpStandbyEntries")
                                }
                            }
                        }
                    }
                }
            }
        }
        scope.launch {
            try {
                while (isConnected) {
                    val socket = server.accept()
                    val accepted = synchronized(stateLock) {
                        if (!isConnected || clients.size >= MaximumClients) false else {
                            clients += socket
                            publishClientCount()
                            true
                        }
                    }
                    if (!accepted) socket.close() else scope.launch { forward(socket) }
                }
            } catch (_: Exception) {
                if (isConnected) fail(null)
            }
        }
    }

    private fun publishClientCount() {
        mutableMetrics.value = mutableMetrics.value.copy(
            activeConnections = clients.size,
            peakConnections = maxOf(clients.size, mutableMetrics.value.peakConnections ?: 0),
        )
    }

    private suspend fun acquireRemote(): BackendHandle = remoteLock.withLock {
        check(isConnected) { "STCP stopped" }
        remote?.let { return@withLock it }
        mutableAvailability.value = mutableAvailability.value.copy(ready = false)
        val startedAt = System.nanoTime()
        var opened: BackendHandle? = null
        try {
            val handle = withTimeout((config.spec as TunnelSpec.Stcp).connectTimeoutSeconds * 1_000L + 2_000L) {
                openOnPrivatePort().also { opened = it }
            }
            if (!isConnected) {
                withContext(NonCancellable) { handle.stop() }
                error("STCP stopped")
            }
            install(handle)
            policy.counters.increment("stcpStandbyResumes")
            policy.counters.add("stcpStandbyResumeMillis", (System.nanoTime() - startedAt) / 1_000_000L)
            handle
        } catch (failure: Exception) {
            if (opened !== remote) withContext(NonCancellable) { runCatching { opened?.stop() } }
            if (isConnected) {
                policy.counters.increment("stcpStandbyResumeFailures")
                fail((failure as? StcpBackendException)?.tunnelError)
            }
            throw failure
        }
    }

    private suspend fun openOnPrivatePort(): BackendHandle {
        // The visitor library binds an explicit port. Retry only the bounded loopback reservation/bind race.
        repeat(3) { attempt ->
            val port = ServerSocket(0, 1, InetAddress.getByName("127.0.0.1")).use { it.localPort }
            try { return openRemote(port) } catch (failure: StcpBackendException) {
                if (failure.tunnelError.code != TunnelErrorCode.PORT_IN_USE || attempt == 2) throw failure
            }
        }
        error("private port unavailable")
    }

    private suspend fun forward(local: Socket) {
        var upstream: Socket? = null
        try {
            val handle = acquireRemote()
            val target = Socket()
            upstream = target
            upstreams += target
            check(isConnected)
            target.connect(InetSocketAddress("127.0.0.1", handle.localEndpoint.port), 2_000)
            target.tcpNoDelay = true
            local.tcpNoDelay = true
            coroutineScope {
                launch { pump(local, target) }
                pump(target, local)
            }
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (_: Exception) {
            // A failed individual visitor handshake or client socket must not stop healthy peer clients.
        } finally {
            runCatching { local.close() }
            upstream?.let { runCatching { it.close() }; upstreams.remove(it) }
            synchronized(stateLock) { clients.remove(local); publishClientCount() }
        }
    }

    private fun pump(from: Socket, to: Socket) {
        val buffer = ByteArray(16 * 1024)
        try {
            while (true) {
                val count = from.getInputStream().read(buffer)
                if (count < 0) break
                if (count > 0) to.getOutputStream().write(buffer, 0, count)
            }
            runCatching { to.shutdownOutput() }
        } catch (failure: Exception) {
            runCatching { from.close() }
            runCatching { to.close() }
            throw failure
        } finally {
            buffer.fill(0)
        }
    }

    override suspend fun reconnectTransport(): Boolean = remoteLock.withLock {
        if (!isConnected) false
        else remote?.let { (it as? RecoveringBackendHandle)?.reconnectTransport() ?: false } ?: true
    }

    override suspend fun stop() {
        if (!stopped.compareAndSet(false, true)) return
        lost.complete(Unit)
        runCatching { server.close() }
        synchronized(stateLock) {
            (clients.toList() + upstreams.toList()).forEach { runCatching { it.close() } }
            clients.clear()
            upstreams.clear()
            publishClientCount()
        }
        scope.cancel()
        try {
            withContext(NonCancellable) {
                remoteLock.withLock {
                    val retiring = remote
                    remote = null
                    retiring?.stop()
                }
            }
        } finally {
            mutableStandby.value = false
            mutableAvailability.value = mutableAvailability.value.copy(ready = false, terminal = true)
        }
    }

    companion object {
        private const val MaximumClients = 32

        suspend fun start(config: TunnelConfig, policy: RuntimeWorkPolicy, openRemote: suspend (Int) -> BackendHandle): BackendHandle {
            val handle = StandbyStcpHandle(config, policy, openRemote)
            try {
                handle.server.reuseAddress = true
                handle.server.bind(InetSocketAddress("127.0.0.1", config.localPort), MaximumClients)
                handle.install(handle.openOnPrivatePort())
                kotlinx.coroutines.currentCoroutineContext().ensureActive()
                handle.launchBackgroundWork()
                return handle
            } catch (failure: Throwable) {
                runCatching { handle.stop() }
                throw failure
            }
        }
    }
}
