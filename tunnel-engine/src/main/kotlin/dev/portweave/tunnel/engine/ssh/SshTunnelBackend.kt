package dev.portweave.tunnel.engine.ssh

import com.jcraft.jsch.HostKeyRepository
import com.jcraft.jsch.Channel
import com.jcraft.jsch.ChannelDirectTCPIP
import com.jcraft.jsch.JSch
import com.jcraft.jsch.JSchException
import com.jcraft.jsch.JSchAlgoNegoFailException
import com.jcraft.jsch.Session
import dev.portweave.core.model.EndpointSource
import dev.portweave.core.model.SshAuthMethod
import dev.portweave.core.model.TunnelConfig
import dev.portweave.core.model.TunnelKind
import dev.portweave.core.model.TunnelSpec
import dev.portweave.tunnel.engine.BackendHandle
import dev.portweave.tunnel.engine.BackendCapabilities
import dev.portweave.tunnel.engine.BackendMetrics
import dev.portweave.tunnel.engine.LocalEndpoint
import dev.portweave.tunnel.engine.TunnelError
import dev.portweave.tunnel.engine.TunnelErrorCode
import java.net.BindException
import java.net.ConnectException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import java.security.Security
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import dev.portweave.core.data.settings.PowerProfile
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.launch
import kotlinx.coroutines.CoroutineStart
import org.bouncycastle.jce.provider.BouncyCastleProvider

class SshCredentials(
    val password: ByteArray? = null,
    val privateKey: ByteArray? = null,
    val passphrase: ByteArray? = null,
    val hostFingerprint: ByteArray,
) : AutoCloseable {
    override fun close() {
        password?.fill(0)
        privateKey?.fill(0)
        passphrase?.fill(0)
        hostFingerprint.fill(0)
    }

    override fun toString(): String = "SshCredentials(<redacted>)"
}

class SshBackendException(
    val tunnelError: TunnelError,
    cause: Throwable? = null,
) : IllegalStateException("SSH backend failed: ${tunnelError.code}", cause)

interface SshBackend {
    suspend fun discoverHostKey(config: TunnelConfig): DiscoveredHostKey
    suspend fun start(config: TunnelConfig, credentials: SshCredentials): BackendHandle

    /**
     * Like [start], but [credentials] may be loaded again later: an idle tunnel can then park its session (standby)
     * and reopen it when a client connects. Backends without standby just start once.
     */
    suspend fun startWithStandby(config: TunnelConfig, credentials: suspend () -> SshCredentials): BackendHandle {
        val loaded = credentials()
        return try { start(config, loaded) } finally { loaded.close() }
    }
}

class SshTunnelBackend internal constructor(
    private val sessionFactory: SshSessionFactory,
    private val workPolicy: dev.portweave.tunnel.engine.RuntimeWorkPolicy = dev.portweave.tunnel.engine.RuntimeWorkPolicy(),
    private val sessions: SshSessionPool = SshSessionPool(),
) : SshBackend {
    constructor(workPolicy: dev.portweave.tunnel.engine.RuntimeWorkPolicy = dev.portweave.tunnel.engine.RuntimeWorkPolicy()) : this(JschSessionFactory, workPolicy)

    override suspend fun discoverHostKey(config: TunnelConfig): DiscoveredHostKey = withContext(Dispatchers.IO) {
        val ssh = requireSsh(config)
        val endpoint = requireRemoteEndpoint(ssh)
        validateDiscovery(ssh, endpoint)
        val repository = DiscoveringSshHostKeyRepository()
        val session = sessionFactory.create(ssh.username, endpoint.host, endpoint.port)
        session.setWorkPolicy(workPolicy)
        try {
            configureIdentityVerification(session, repository)
            val failure = try {
                session.connectCancellable(secondsToMillis(ssh.connectTimeoutSeconds))
                null
            } catch (exception: Exception) {
                exception
            }
            if (failure is CancellationException) throw failure
            repository.result() ?: throw (failure?.let { mapFailure(it) } ?: SshBackendException(
                TunnelError(TunnelErrorCode.SSH_FORWARD_FAILED, true, "ssh_host_key_discovery_failed"),
            ))
        } finally {
            session.disconnectSafely()
        }
    }

    override suspend fun startWithStandby(
        config: TunnelConfig,
        credentials: suspend () -> SshCredentials,
    ): BackendHandle {
        val loaded = credentials()
        val handle = try { start(config, loaded) } finally { loaded.close() }
        handle.enableStandby(credentials, config.standbyPolicy)
        return handle
    }

    override suspend fun start(config: TunnelConfig, credentials: SshCredentials): SshBackendHandle =
        withContext(Dispatchers.IO) {
            val ssh = requireSsh(config)
            val endpoint = requireRemoteEndpoint(ssh)
            validateStart(config, ssh, endpoint, credentials)
            val key = SshSessionKey(
                host = endpoint.host,
                port = endpoint.port,
                username = ssh.username,
                authMethod = ssh.authMethod,
                keepAliveSeconds = ssh.keepAliveSeconds,
                secretDigest = SshSessionIdentity.secretDigest(credentials),
                hostKeyDigest = SshSessionIdentity.hostKeyDigest(credentials),
            )
            val lease = sessions.acquire(key, workPolicy) {
                connectSession(config, ssh, endpoint, credentials)
            }
            try {
                val boundPort = lease.handle.setPortForwardingL(
                    "127.0.0.1",
                    config.localPort,
                    ssh.remoteTargetHost,
                    ssh.remoteTargetPort,
                )
                SshBackendHandle(lease, boundPort, workPolicy)
            } catch (cancellation: CancellationException) {
                lease.close(config.localPort)
                throw cancellation
            } catch (failure: Exception) {
                lease.close(config.localPort)
                throw mapFailure(failure, ssh.authMethod)
            }
        }

    /**
     * Establishes one physical session. Every mapping that joins an existing [SshSessionPool] entry skips this, which
     * is the whole point: its heartbeat, host-key pinning and authentication already happened for the same identity.
     */
    private suspend fun connectSession(
        config: TunnelConfig,
        ssh: TunnelSpec.Ssh,
        endpoint: EndpointSource.Remote,
        credentials: SshCredentials,
    ): SshSessionHandle {
        val fingerprint = credentials.hostFingerprint.toString(Charsets.UTF_8)
        val repository = PinnedSshHostKeyRepository(fingerprint)
        val session = sessionFactory.create(ssh.username, endpoint.host, endpoint.port)
        session.setWorkPolicy(workPolicy)
        val startedAtNanos = System.nanoTime()
        try {
            configureIdentityVerification(session, repository)
            session.setConfig("PreferredAuthentications", ssh.authMethod.preferredAuthentications())
            val configuredKeepAliveMillis = ssh.keepAliveSeconds * 1_000L
            // Arm the long fallback before JSch starts its reader, so its first read cannot send an early ping.
            session.setServerAliveInterval(SshHeartbeat.backstopIntervalMillis(
                workPolicy.heartbeat.intervalMillis(configuredKeepAliveMillis),
                configuredKeepAliveMillis,
            ))
            when (ssh.authMethod) {
                SshAuthMethod.PASSWORD -> session.setPassword(requireNotNull(credentials.password))
                SshAuthMethod.PRIVATE_KEY -> session.addIdentity(
                    "portweave-${config.id}",
                    requireNotNull(credentials.privateKey),
                    credentials.passphrase,
                )
            }
            session.connectCancellable(secondsToMillis(ssh.connectTimeoutSeconds))
            if (repository.mismatchObserved || repository.matchedFingerprint == null) {
                throw SshBackendException(
                    TunnelError(TunnelErrorCode.SSH_HOST_KEY_MISMATCH, false, "ssh_host_key_mismatch"),
                )
            }
            session.setHandshakeLatency((System.nanoTime() - startedAtNanos) / 1_000_000L)
            session.startHeartbeat(workPolicy, secondsToMillis(ssh.keepAliveSeconds).toLong())
            return session
        } catch (cancellation: CancellationException) {
            session.disconnectSafely()
            throw cancellation
        } catch (failure: SshBackendException) {
            session.disconnectSafely()
            throw failure
        } catch (failure: Exception) {
            session.disconnectSafely()
            if (repository.mismatchObserved) {
                throw SshBackendException(
                    TunnelError(TunnelErrorCode.SSH_HOST_KEY_MISMATCH, false, "ssh_host_key_mismatch"),
                )
            }
            throw mapFailure(failure, ssh.authMethod)
        }
    }

    private fun configureIdentityVerification(session: SshSessionHandle, repository: HostKeyRepository) {
        session.setHostKeyRepository(repository)
        session.setConfig("StrictHostKeyChecking", "yes")
        session.setConfig("kex", AllowedKexAlgorithms)
        session.setConfig("server_host_key", AllowedHostKeyAlgorithms)
    }

    private fun validateDiscovery(ssh: TunnelSpec.Ssh, endpoint: EndpointSource.Remote) {
        require(endpoint.host.isNotBlank() && endpoint.port in 1..65535)
        require(ssh.username.isNotBlank())
        require(ssh.connectTimeoutSeconds in 1..120)
    }

    private fun validateStart(
        config: TunnelConfig,
        ssh: TunnelSpec.Ssh,
        endpoint: EndpointSource.Remote,
        credentials: SshCredentials,
    ) {
        try {
            validateDiscovery(ssh, endpoint)
            require(config.localPort in 1024..65535)
            require(ssh.identity.logicalHost.isNotBlank() && ssh.identity.logicalPort in 1..65535)
            require(ssh.remoteTargetHost.isNotBlank() && ssh.remoteTargetPort in 1..65535)
            require(ssh.keepAliveSeconds in 1..300)
            require(credentials.hostFingerprint.isNotEmpty())
            when (ssh.authMethod) {
                SshAuthMethod.PASSWORD -> require(credentials.password != null && credentials.password.isNotEmpty())
                SshAuthMethod.PRIVATE_KEY ->
                    require(
                        credentials.privateKey != null && credentials.privateKey.isNotEmpty() &&
                            credentials.privateKey.size <= MaxPrivateKeyBytes,
                    )
            }
        } catch (failure: IllegalArgumentException) {
            throw SshBackendException(
                TunnelError(TunnelErrorCode.CONFIG_INVALID, false, "ssh_config_invalid"),
                failure,
            )
        }
    }

    private fun requireSsh(config: TunnelConfig): TunnelSpec.Ssh = config.spec as? TunnelSpec.Ssh
        ?: throw SshBackendException(TunnelError(TunnelErrorCode.CONFIG_INVALID, false, "not_ssh_config"))

    private fun requireRemoteEndpoint(ssh: TunnelSpec.Ssh): EndpointSource.Remote =
        ssh.endpoint as? EndpointSource.Remote ?: throw SshBackendException(
            TunnelError(TunnelErrorCode.CONFIG_INVALID, false, "ssh_dependency_not_resolved"),
        )

    private fun mapFailure(failure: Exception, authMethod: SshAuthMethod? = null): SshBackendException {
        val causes = generateSequence<Throwable>(failure) { it.cause }.toList()
        fun hasMessage(vararg markers: String) = causes.filterIsInstance<JSchException>().any { cause ->
            markers.any { cause.message.orEmpty().contains(it, ignoreCase = true) }
        }
        val error = when {
            causes.any { it is BindException } -> TunnelError(TunnelErrorCode.PORT_IN_USE, false, "local_port_in_use")
            causes.any { it is UnknownHostException } -> TunnelError(TunnelErrorCode.DNS_FAILED, true, "dns_failed")
            causes.any { it is SocketTimeoutException } -> TunnelError(TunnelErrorCode.CONNECT_TIMEOUT, true, "connect_timeout")
            causes.any { it is ConnectException } -> TunnelError(TunnelErrorCode.CONNECTION_REFUSED, true, "connection_refused")
            causes.any { it is JSchAlgoNegoFailException } || hasMessage("Algorithm negotiation fail") ->
                TunnelError(TunnelErrorCode.SSH_ALGORITHM_UNSUPPORTED, false, "ssh_algorithm_unsupported")
            hasMessage("invalid privatekey", "invalid private key") ->
                TunnelError(TunnelErrorCode.SSH_PRIVATE_KEY_INVALID, false, "ssh_private_key_invalid")
            hasMessage("Incorrect passphrase provided") ->
                TunnelError(TunnelErrorCode.SSH_PASSPHRASE_INVALID, false, "ssh_passphrase_invalid")
            hasMessage("Auth fail", "Auth cancel", "USERAUTH fail") ->
                TunnelError(TunnelErrorCode.SSH_AUTH_FAILED, false, when (authMethod) {
                    SshAuthMethod.PRIVATE_KEY -> "ssh_public_key_rejected"
                    SshAuthMethod.PASSWORD -> "ssh_password_rejected"
                    null -> "ssh_auth_failed"
                })
            failure.message.orEmpty().contains("PortForwardingL", true) ->
                TunnelError(TunnelErrorCode.PORT_IN_USE, false, "local_port_in_use")
            else -> TunnelError(TunnelErrorCode.SSH_FORWARD_FAILED, true, "ssh_forward_failed")
        }
        return SshBackendException(error, failure)
    }

    private companion object {
        const val AllowedKexAlgorithms =
            "curve25519-sha256,curve25519-sha256@libssh.org," +
                "ecdh-sha2-nistp256,ecdh-sha2-nistp384,ecdh-sha2-nistp521," +
                "diffie-hellman-group16-sha512,diffie-hellman-group14-sha256"
        const val AllowedHostKeyAlgorithms =
            "ssh-ed25519,ecdsa-sha2-nistp521,ecdsa-sha2-nistp384,ecdsa-sha2-nistp256," +
                "rsa-sha2-512,rsa-sha2-256"
        const val MaxPrivateKeyBytes = 256 * 1024
    }
}

class SshBackendHandle internal constructor(
    private val attachment: SessionAttachment,
    private val port: Int,
    private val workPolicy: dev.portweave.tunnel.engine.RuntimeWorkPolicy = dev.portweave.tunnel.engine.RuntimeWorkPolicy(),
) : BackendHandle {
    /** A handle that owns its session outright; the unshared path used by tests and by single-mapping servers. */
    internal constructor(
        session: SshSessionHandle,
        port: Int,
        workPolicy: dev.portweave.tunnel.engine.RuntimeWorkPolicy = dev.portweave.tunnel.engine.RuntimeWorkPolicy(),
    ) : this(SoloAttachment(session, workPolicy), port, workPolicy)

    private val session: SshSessionHandle get() = attachment.handle

    override val kind = TunnelKind.SSH
    override val localEndpoint = LocalEndpoint("127.0.0.1", port)
    override val isConnected: Boolean get() = session.isConnected
    override val capabilities: BackendCapabilities get() = session.capabilities.copy(handshakeLatency = true)
    /**
     * Metrics belong to the session, so mappings that share one report the same connection count and byte totals.
     * Standby relies on that session-wide count: no client on any mapping is exactly when the session may park.
     */
    override val metrics: StateFlow<BackendMetrics> get() = session.metrics
    override val standby: StateFlow<Boolean> get() = session.standbyState

    internal fun enableStandby(credentials: suspend () -> SshCredentials, setting: dev.portweave.core.model.StandbyPolicy) =
        attachment.enableStandby(credentials, setting)
    override fun setDependencyInUse(inUse: Boolean) = attachment.setDependencyInUse(inUse)

    override suspend fun awaitConnectionLost() {
        val lost = session.connectionLost
        while (session.isConnected && lost?.isCompleted != true) {
            kotlinx.coroutines.currentCoroutineContext().ensureActive()
            workPolicy.counters.increment("sshStateChecks")
            if (lost == null) {
                workPolicy.awaitNextCheck(metrics)
            } else if (session.standbyState.value) {
                // Parked: there is no session that could miss a signal, so no safety timer either.
                merge(flow { lost.await(); emit(Unit) }, session.standbyState.filter { !it }.map { }).first()
            } else {
                // Event-driven: the socket reports its own close. The rare timeout only guards a missed signal.
                withTimeoutOrNull(SafetyCheckMillis) { lost.await() }
            }
        }
    }

    override suspend fun stop() = withContext(NonCancellable + Dispatchers.IO) { attachment.close(port) }

    private companion object {
        const val SafetyCheckMillis = 60_000L
    }
}

internal interface SshSessionFactory {
    fun create(username: String, host: String, port: Int): SshSessionHandle
}

internal interface SshSessionHandle {
    val isConnected: Boolean
    val capabilities: BackendCapabilities get() = BackendCapabilities()
    val metrics: StateFlow<BackendMetrics> get() = kotlinx.coroutines.flow.MutableStateFlow(BackendMetrics())
    /** Completes when the established connection ends; null makes [SshBackendHandle] fall back to polling. */
    val connectionLost: Deferred<Unit>? get() = null
    /** True while an idle session is parked; the local listener stays bound and reopens it on demand. */
    val standbyState: StateFlow<Boolean> get() = NeverStandby
    fun enableStandby(
        policy: dev.portweave.tunnel.engine.RuntimeWorkPolicy,
        credentials: suspend () -> SshCredentials,
        setting: dev.portweave.core.model.StandbyPolicy = dev.portweave.core.model.StandbyPolicy.FOLLOW_GLOBAL,
    ) = Unit
    fun setDependencyInUse(inUse: Boolean) {}
    fun setHostKeyRepository(repository: HostKeyRepository)
    fun setConfig(key: String, value: String)
    fun setServerAliveInterval(intervalMillis: Int)
    fun setWorkPolicy(policy: dev.portweave.tunnel.engine.RuntimeWorkPolicy) = Unit
    fun setHandshakeLatency(millis: Long) = Unit
    /** Hands keepalive timing to the shared [dev.portweave.tunnel.engine.HeartbeatCoordinator]; no-op when unsupported. */
    fun startHeartbeat(policy: dev.portweave.tunnel.engine.RuntimeWorkPolicy, configuredMillis: Long) = Unit
    fun addIdentity(name: String, privateKey: ByteArray, passphrase: ByteArray?)
    fun setPassword(password: ByteArray)
    fun connect(timeoutMillis: Int)
    fun setPortForwardingL(bindAddress: String, localPort: Int, remoteHost: String, remotePort: Int): Int
    /** Closes one mapping's listener while the session may still serve other mappings; no-op by default. */
    fun closePortForwarding(port: Int) {}
    fun disconnect()
}

private object JschSessionFactory : SshSessionFactory {
    override fun create(username: String, host: String, port: Int): SshSessionHandle {
        ensureBouncyCastle()
        return JschSessionHandle(JSch(), username, host, port)
    }
}

/**
 * One SSH tunnel's connection to its server. It records how its first session was set up, so that in standby it can
 * drop the session while idle and replay that setup on a fresh session (with freshly loaded credentials) when the
 * next client connects. The local listener and metrics belong to the handle and survive such a swap.
 */
private class JschSessionHandle(
    private val jsch: JSch,
    private val username: String,
    private val host: String,
    private val port: Int,
) : SshSessionHandle {
    private inner class Live(val session: Session) {
        val socketFactory = DisconnectAwareSocketFactory().also(session::setSocketFactory)
        @Volatile var retired = false
        @Volatile var heartbeat: Job? = null
    }

    private val forwarders = ConcurrentHashMap.newKeySet<LoopbackForwarder>()
    private val metricsTracker = SshMetricsTracker()
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val lost = CompletableDeferred<Unit>()
    private val mutableStandby = MutableStateFlow(false)
    private val swapLock = Any()
    private val lifecycleLock = Any()
    private val closed = AtomicBoolean(false)
    private val reopening = java.util.concurrent.atomic.AtomicReference<Live?>()
    private val dependencyInUse = MutableStateFlow(false)
    @Volatile private var live = Live(jsch.getSession(username, host, port))

    // The recorded setup, replayed when a session is reopened after standby. No secrets are kept here.
    private val configs = LinkedHashMap<String, String>()
    private var hostKeyRepository: HostKeyRepository? = null
    private var aliveIntervalMillis = 0
    private var connectTimeoutMillis = 0
    private var identityName: String? = null
    private var policy: dev.portweave.tunnel.engine.RuntimeWorkPolicy? = null
    private var keepAliveMillis = 0L
    private var standbyJob: Job? = null
    @Volatile private var reopenCredentials: (suspend () -> SshCredentials)? = null

    override val isConnected: Boolean get() = !lost.isCompleted && (mutableStandby.value || live.session.isConnected)
    override val connectionLost: Deferred<Unit> get() = lost
    override val standbyState: StateFlow<Boolean> = mutableStandby
    override val capabilities = BackendCapabilities(byteCounters = true, activeConnectionCount = true)
    override val metrics: StateFlow<BackendMetrics> = metricsTracker.metrics
    override fun setHostKeyRepository(repository: HostKeyRepository) {
        hostKeyRepository = repository
        jsch.setHostKeyRepository(repository)
        live.session.setHostKeyRepository(repository)
    }
    override fun setConfig(key: String, value: String) {
        configs[key] = value
        live.session.setConfig(key, value)
    }
    override fun setServerAliveInterval(intervalMillis: Int) {
        aliveIntervalMillis = intervalMillis
        live.session.serverAliveInterval = intervalMillis
    }
    override fun setWorkPolicy(policy: dev.portweave.tunnel.engine.RuntimeWorkPolicy) {
        this.policy = policy
        metricsTracker.policy = policy
    }
    override fun setHandshakeLatency(millis: Long) = metricsTracker.handshakeLatency(millis)
    override fun startHeartbeat(policy: dev.portweave.tunnel.engine.RuntimeWorkPolicy, configuredMillis: Long) {
        this.policy = policy
        keepAliveMillis = configuredMillis
        startHeartbeat(live)
    }

    private fun startHeartbeat(target: Live) {
        val policy = policy ?: return
        if (keepAliveMillis <= 0) return
        val session = target.session
        val transport = object : SshKeepAliveTransport {
            override val isConnected: Boolean get() = session.isConnected
            override fun observeActivity(onReceived: () -> Unit, onSent: () -> Unit) =
                target.socketFactory.observeActivity(onReceived, onSent)
            override fun readMark(): Long = target.socketFactory.readMark()
            override suspend fun awaitReadAfter(mark: Long, timeoutMillis: Long) =
                target.socketFactory.awaitReadAfter(mark, timeoutMillis)
            override fun sendKeepAlive() = session.sendKeepAliveMsg()
            override fun setBackstopIntervalMillis(intervalMillis: Int) { session.serverAliveInterval = intervalMillis }
            override fun declareDead() = session.disconnect()
        }
        target.heartbeat = scope.launch { SshHeartbeat(transport, policy.heartbeat, keepAliveMillis, policy.counters).run() }
    }

    override fun enableStandby(
        policy: dev.portweave.tunnel.engine.RuntimeWorkPolicy,
        credentials: suspend () -> SshCredentials,
        setting: dev.portweave.core.model.StandbyPolicy,
    ) {
        this.policy = policy
        reopenCredentials = credentials
        standbyJob?.cancel()
        standbyJob = scope.launch {
            combine(policy.profile, policy.visible, metricsTracker.metrics, mutableStandby, dependencyInUse) { _, _, metrics, parked, required ->
                policy.allowsStandby(setting) && !required && metrics.activeConnections == 0 && !parked
            }.distinctUntilChanged().collectLatest { idle ->
                if (idle) {
                    delay(policy.standbyAfterIdleMillis)
                    enterStandby(policy, setting)
                }
            }
        }
    }

    override fun setDependencyInUse(inUse: Boolean) { dependencyInUse.value = inUse }

    private fun enterStandby(policy: dev.portweave.tunnel.engine.RuntimeWorkPolicy, setting: dev.portweave.core.model.StandbyPolicy) = synchronized(swapLock) {
        if (closed.get() || dependencyInUse.value || !policy.allowsStandby(setting)) return@synchronized
        val current = live
        if (mutableStandby.value || lost.isCompleted || !current.session.isConnected) return@synchronized
        if (metricsTracker.metrics.value.activeConnections != 0) return@synchronized
        current.retired = true
        current.heartbeat?.cancel()
        runCatching { current.session.disconnect() }
        jsch.removeAllIdentity()
        mutableStandby.value = true
        policy.counters.increment("sshStandbyEntries")
    }

    /** The session a new client should use; after standby this blocks the client's thread while reconnecting. */
    private fun acquireSession(): Session = synchronized(swapLock) {
        if (closed.get() || lost.isCompleted) throw java.io.IOException("ssh session lost")
        if (!mutableStandby.value) return@synchronized live.session.takeIf { it.isConnected }
            ?: throw java.io.IOException("ssh session lost")
        val credentials = reopenCredentials ?: throw java.io.IOException("ssh standby cannot reopen")
        try {
            kotlinx.coroutines.runBlocking(scope.coroutineContext) { reopen(credentials) }
        } catch (failure: Exception) {
            // Let the runner restart the tunnel: its normal start path maps the error and applies retry tiers.
            lost.complete(Unit)
            throw java.io.IOException("ssh standby reopen failed", failure)
        }
        live.session
    }

    private suspend fun reopen(credentials: suspend () -> SshCredentials) {
        val next = Live(jsch.getSession(username, host, port))
        reopening.set(next)
        var secrets: SshCredentials? = null
        val startedAt = System.nanoTime()
        try {
            kotlinx.coroutines.currentCoroutineContext().ensureActive()
            secrets = credentials()
            kotlinx.coroutines.currentCoroutineContext().ensureActive()
            hostKeyRepository?.let(next.session::setHostKeyRepository)
            configs.forEach { (key, value) -> next.session.setConfig(key, value) }
            next.session.serverAliveInterval = aliveIntervalMillis
            val name = identityName
            when {
                name != null -> addIdentity(name, requireNotNull(secrets.privateKey), secrets.passphrase)
                else -> next.session.setPassword(requireNotNull(secrets.password))
            }
            next.socketFactory.connectTimeoutMillis = connectTimeoutMillis
            next.session.connect(connectTimeoutMillis)
            kotlinx.coroutines.currentCoroutineContext().ensureActive()
            (hostKeyRepository as? PinnedSshHostKeyRepository)?.let { pinned ->
                if (pinned.mismatchObserved || pinned.matchedFingerprint == null) error("ssh_host_key_mismatch")
            }
            synchronized(lifecycleLock) {
                check(!closed.get()) { "ssh session stopped" }
                watchForLoss(next)
                live = next
                mutableStandby.value = false
                startHeartbeat(next)
            }
            policy?.counters?.increment("sshStandbyResumes")
            policy?.counters?.add("sshStandbyResumeMillis", (System.nanoTime() - startedAt) / 1_000_000L)
        } catch (failure: Exception) {
            runCatching { next.session.disconnect() }
            jsch.removeAllIdentity()
            throw failure
        } finally {
            secrets?.close()
            reopening.compareAndSet(next, null)
            if (live !== next || closed.get()) {
                next.socketFactory.abort()
                runCatching { next.session.disconnect() }
            }
        }
    }

    private fun watchForLoss(target: Live) {
        target.socketFactory.connectionLost.invokeOnCompletion { if (!target.retired) lost.complete(Unit) }
    }

    override fun addIdentity(name: String, privateKey: ByteArray, passphrase: ByteArray?) {
        identityName = name
        try {
            // Load without a passphrase so an encrypted key can be distinguished from a bad key.
            jsch.addIdentity(name, privateKey, null, null)
        } catch (failure: JSchException) {
            throw SshBackendException(
                TunnelError(TunnelErrorCode.SSH_PRIVATE_KEY_INVALID, false, "ssh_private_key_invalid"),
                failure,
            )
        }
        val identity = jsch.identityRepository.identities.single()
        if (!identity.isEncrypted) return
        if (passphrase == null || passphrase.isEmpty()) {
            throw SshBackendException(
                TunnelError(TunnelErrorCode.SSH_PASSPHRASE_REQUIRED, false, "ssh_passphrase_required"),
            )
        }
        val phrase = passphrase.copyOf()
        try {
            if (!identity.setPassphrase(phrase)) {
                throw SshBackendException(
                    TunnelError(TunnelErrorCode.SSH_PASSPHRASE_INVALID, false, "ssh_passphrase_invalid"),
                )
            }
        } catch (failure: JSchException) {
            throw SshBackendException(
                TunnelError(TunnelErrorCode.SSH_PASSPHRASE_INVALID, false, "ssh_passphrase_invalid"),
                failure,
            )
        } finally {
            phrase.fill(0)
        }
    }
    override fun setPassword(password: ByteArray) = live.session.setPassword(password)
    override fun connect(timeoutMillis: Int) {
        connectTimeoutMillis = timeoutMillis
        val current = live
        current.socketFactory.connectTimeoutMillis = timeoutMillis
        current.session.connect(timeoutMillis)
        watchForLoss(current)
    }
    override fun setPortForwardingL(
        bindAddress: String,
        localPort: Int,
        remoteHost: String,
        remotePort: Int,
    ): Int {
        require(bindAddress == "127.0.0.1") { "Only IPv4 loopback forwarding is supported" }
        val forwarder = LoopbackForwarder(
            ::acquireSession,
            localPort,
            remoteHost,
            remotePort,
            metricsTracker,
        ) { forwarders.remove(it) }
        val boundPort = forwarder.start()
        forwarders += forwarder
        return boundPort
    }
    /** Detaches one mapping without touching the session other mappings still use. */
    override fun closePortForwarding(port: Int) {
        forwarders.firstOrNull { it.port == port }?.close()
    }

    override fun disconnect() {
        val current = synchronized(lifecycleLock) {
            if (!closed.compareAndSet(false, true)) return
            live
        }
        lost.complete(Unit)
        scope.cancel()
        reopening.get()?.let { pending ->
            pending.socketFactory.abort()
            runCatching { pending.session.disconnect() }
        }
        forwarders.toList().forEach(LoopbackForwarder::close)
        forwarders.clear()
        try {
            current.session.disconnect()
        } finally {
            current.socketFactory.abort()
            jsch.removeAllIdentity()
            metricsTracker.close()
            mutableStandby.value = false
            lost.complete(Unit)
        }
    }
}

private class LoopbackForwarder(
    /** Supplies a connected session for each new client; may reconnect a parked session first. */
    private val sessions: () -> Session,
    private val requestedPort: Int,
    private val remoteHost: String,
    private val remotePort: Int,
    private val metrics: SshMetricsTracker,
    private val onClosed: (LoopbackForwarder) -> Unit,
) : AutoCloseable {
    private val running = AtomicBoolean(false)
    private val serverSocket = ServerSocket()
    private val sockets = ConcurrentHashMap.newKeySet<Socket>()
    private val channels = ConcurrentHashMap.newKeySet<Channel>()
    private val executor = Executors.newCachedThreadPool { task ->
        Thread(task, "portweave-ssh-forward").apply { isDaemon = true }
    }

    /** The port actually bound; valid once [start] returned. */
    val port: Int get() = serverSocket.localPort

    fun start(): Int {
        // Reconnects must be able to bind while old client connections are in TIME_WAIT.
        serverSocket.reuseAddress = true
        serverSocket.bind(
            InetSocketAddress(InetAddress.getByName("127.0.0.1"), requestedPort),
            ListenBacklog,
        )
        running.set(true)
        executor.execute(::acceptLoop)
        return serverSocket.localPort
    }

    private fun acceptLoop() {
        try {
            while (running.get()) {
                val socket = try {
                    serverSocket.accept()
                } catch (_: Exception) {
                    break
                }
                if (!running.get()) {
                    socket.close()
                    break
                }
                if (sockets.size >= MaximumClients) {
                    socket.close()
                    continue
                }
                sockets += socket
                metrics.connectionOpened()
                try {
                    executor.execute { forward(socket) }
                } catch (_: java.util.concurrent.RejectedExecutionException) {
                    runCatching { socket.close() }
                    sockets.remove(socket)
                    metrics.connectionClosed()
                }
            }
        } finally {
            if (running.get()) close()
        }
    }

    private fun forward(socket: Socket) {
        var channel: ChannelDirectTCPIP? = null
        try {
            socket.tcpNoDelay = true
            channel = sessions().openChannel("direct-tcpip") as ChannelDirectTCPIP
            channels += channel
            channel.setHost(remoteHost)
            channel.setPort(remotePort)
            channel.setOrgIPAddress("127.0.0.1")
            channel.setOrgPort(socket.port)
            val fromRemote = channel.inputStream
            val toRemote = channel.outputStream
            channel.connect(ChannelConnectTimeoutMillis)

            val upload = executor.submit {
                try {
                    socket.getInputStream().copyBoundedTo(toRemote, metrics::uploaded)
                } finally {
                    runCatching { toRemote.close() }
                }
            }
            try {
                fromRemote.copyBoundedTo(socket.getOutputStream(), metrics::downloaded)
                runCatching { socket.shutdownOutput() }
            } finally {
                runCatching { upload.get(StopWaitSeconds, TimeUnit.SECONDS) }
            }
        } catch (_: Exception) {
            // Per-client forwarding errors close only that client; the SSH session remains reusable.
        } finally {
            channel?.disconnect()
            channel?.let(channels::remove)
            runCatching { socket.close() }
            sockets.remove(socket)
            metrics.connectionClosed()
        }
    }

    override fun close() {
        if (!running.compareAndSet(true, false)) return
        runCatching { serverSocket.close() }
        sockets.toList().forEach { runCatching { it.close() } }
        channels.toList().forEach { runCatching { it.disconnect() } }
        executor.shutdownNow()
        runCatching { executor.awaitTermination(StopWaitSeconds, TimeUnit.SECONDS) }
        onClosed(this)
    }

    private companion object {
        const val ChannelConnectTimeoutMillis = 10_000
        const val ListenBacklog = 128
        const val MaximumClients = 128
        const val StopWaitSeconds = 2L
    }
}

private fun java.io.InputStream.copyBoundedTo(
    output: java.io.OutputStream,
    onBytes: (Long) -> Unit,
) {
    val buffer = ByteArray(16 * 1024)
    try {
        while (true) {
            val read = read(buffer)
            if (read < 0) break
            if (read == 0) continue
            output.write(buffer, 0, read)
            output.flush()
            onBytes(read.toLong())
        }
    } finally {
        buffer.fill(0)
    }
}

private suspend fun SshSessionHandle.connectCancellable(timeoutMillis: Int) = coroutineScope {
    val connecting = AtomicBoolean(true)
    val closer = launch(Dispatchers.IO, start = CoroutineStart.UNDISPATCHED) {
        try { awaitCancellation() } finally { if (connecting.get()) disconnectSafely() }
    }
    try {
        connect(timeoutMillis)
        kotlinx.coroutines.currentCoroutineContext().ensureActive()
    } finally {
        connecting.set(false)
        closer.cancel()
    }
}

private fun SshSessionHandle.disconnectSafely() {
    try {
        disconnect()
    } catch (_: Exception) {
        // Best-effort cleanup must not replace the primary result.
    }
}

private fun SshAuthMethod.preferredAuthentications(): String = when (this) {
    SshAuthMethod.PASSWORD -> "password"
    SshAuthMethod.PRIVATE_KEY -> "publickey"
}

private fun secondsToMillis(seconds: Int): Int {
    require(seconds in 1..Int.MAX_VALUE / 1_000)
    return seconds * 1_000
}

private val NeverStandby: StateFlow<Boolean> = MutableStateFlow(false)

private val ProviderLock = Any()

private fun ensureBouncyCastle() = synchronized(ProviderLock) {
    val current = Security.getProvider(BouncyCastleProvider.PROVIDER_NAME)
    if (current?.javaClass?.name == BouncyCastleProvider::class.java.name) return@synchronized
    if (current != null) Security.removeProvider(BouncyCastleProvider.PROVIDER_NAME)
    Security.addProvider(BouncyCastleProvider())
}
