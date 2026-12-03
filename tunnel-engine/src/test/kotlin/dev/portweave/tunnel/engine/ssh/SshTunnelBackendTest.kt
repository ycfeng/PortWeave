package dev.portweave.tunnel.engine.ssh

import com.jcraft.jsch.HostKeyRepository
import com.jcraft.jsch.JSchException
import dev.portweave.core.model.EndpointSource
import dev.portweave.core.model.SshAuthMethod
import dev.portweave.core.model.SshServerIdentity
import dev.portweave.core.model.StandbyPolicy
import dev.portweave.core.model.TunnelConfig
import dev.portweave.core.model.TunnelKind
import dev.portweave.core.model.TunnelSpec
import dev.portweave.tunnel.engine.RuntimeWorkPolicy
import dev.portweave.tunnel.engine.TunnelErrorCode
import java.util.concurrent.CopyOnWriteArrayList
import java.net.SocketTimeoutException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.Job
import kotlinx.coroutines.withContext
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test

class SshTunnelBackendTest {
    @Test
    fun cancelledCallerStillDisconnectsSession() = runBlocking {
        val key = "test-host-key".toByteArray()
        val session = RecordingSession("test", key)
        session.setHostKeyRepository(PinnedSshHostKeyRepository(SshHostKeyFingerprint.sha256(key)))
        session.connect(1)
        val handle = SshBackendHandle(session, 15432)
        val job = Job()
        runCatching {
            withContext(job) {
                job.cancel()
                handle.stop()
            }
        }
        assertFalse(session.isConnected)
        assertTrue("disconnect" in session.operations)
    }

    @Test
    fun discoveryPerformsNoAuthenticationAndReturnsPin() = runBlocking {
        val hostKey = "discover-host-key".toByteArray()
        val factory = RecordingFactory(hostKey)

        val discovered = SshTunnelBackend(factory).discoverHostKey(config())

        assertEquals(SshHostKeyFingerprint.sha256(hostKey), discovered.sha256Fingerprint)
        val operations = factory.sessions.single().operations
        assertFalse("password" in operations)
        assertFalse("identity" in operations)
        assertFalse("forward" in operations)
        assertTrue(operations.indexOf("repository") < operations.indexOf("connect"))
        assertTrue("config:kex" in operations)
        assertTrue("config:server_host_key" in operations)
    }

    @Test
    fun passwordAuthenticationBindsLoopbackOnlyAndStopsSession() = runBlocking {
        val hostKey = "password-host-key".toByteArray()
        val factory = RecordingFactory(hostKey)
        val backend = SshTunnelBackend(factory)
        val credentials = SshCredentials(
            password = "password".toByteArray(),
            hostFingerprint = SshHostKeyFingerprint.sha256(hostKey).toByteArray(),
        )

        val handle = backend.start(config(), credentials)
        handle.stop()

        val session = factory.sessions.single()
        assertTrue(session.operations.indexOf("repository") < session.operations.indexOf("password"))
        assertTrue(session.operations.indexOf("connect") < session.operations.indexOf("forward"))
        assertEquals("127.0.0.1", session.bindAddress)
        assertFalse(session.isConnected)
    }

    @Test
    fun privateKeyAuthenticationUsesBytesWithoutPassword() = runBlocking {
        val hostKey = "private-key-host".toByteArray()
        val factory = RecordingFactory(hostKey)
        val credentials = SshCredentials(
            privateKey = "private-key".toByteArray(),
            passphrase = "phrase".toByteArray(),
            hostFingerprint = SshHostKeyFingerprint.sha256(hostKey).toByteArray(),
        )

        SshTunnelBackend(factory).start(config(auth = SshAuthMethod.PRIVATE_KEY), credentials).stop()

        assertTrue("identity" in factory.sessions.single().operations)
        assertFalse("password" in factory.sessions.single().operations)
    }

    @Test
    fun hostIdentityMismatchFailsBeforeForwarding() {
        val factory = RecordingFactory("actual-key".toByteArray())
        val credentials = SshCredentials(
            password = "password".toByteArray(),
            hostFingerprint = SshHostKeyFingerprint.sha256("different-key".toByteArray()).toByteArray(),
        )

        val failure = assertThrows(SshBackendException::class.java) {
            runBlocking { SshTunnelBackend(factory).start(config(), credentials) }
        }

        assertEquals(TunnelErrorCode.SSH_HOST_KEY_MISMATCH, failure.tunnelError.code)
        assertFalse("forward" in factory.sessions.single().operations)
    }

    @Test
    fun connectionFailuresKeepTheirSpecificReasonAndReleaseSession() {
        val cases = listOf(
            Triple(JSchException("invalid privatekey: sensitive input"), TunnelErrorCode.SSH_PRIVATE_KEY_INVALID, "ssh_private_key_invalid"),
            Triple(JSchException("Incorrect passphrase provided."), TunnelErrorCode.SSH_PASSPHRASE_INVALID, "ssh_passphrase_invalid"),
            Triple(JSchException("Algorithm negotiation fail: server proposal"), TunnelErrorCode.SSH_ALGORITHM_UNSUPPORTED, "ssh_algorithm_unsupported"),
            Triple(JSchException("Auth fail for methods 'publickey'"), TunnelErrorCode.SSH_AUTH_FAILED, "ssh_public_key_rejected"),
            Triple(JSchException("wrapped", JSchException("Auth fail")), TunnelErrorCode.SSH_AUTH_FAILED, "ssh_public_key_rejected"),
            Triple(JSchException("wrapped", SocketTimeoutException()), TunnelErrorCode.CONNECT_TIMEOUT, "connect_timeout"),
        )
        cases.forEach { (exception, code, messageKey) ->
            val hostKey = "failure-host".toByteArray()
            val factory = RecordingFactory(hostKey, connectFailure = exception)
            SshCredentials(
                privateKey = "private-key".toByteArray(),
                hostFingerprint = SshHostKeyFingerprint.sha256(hostKey).toByteArray(),
            ).use { credentials ->
                val failure = assertThrows(SshBackendException::class.java) {
                    runBlocking { SshTunnelBackend(factory).start(config(auth = SshAuthMethod.PRIVATE_KEY), credentials) }
                }
                assertEquals(code, failure.tunnelError.code)
                assertEquals(messageKey, failure.tunnelError.messageKey)
                assertEquals(code == TunnelErrorCode.CONNECT_TIMEOUT, failure.tunnelError.retryable)
                assertFalse(failure.message.orEmpty().contains("sensitive input"))
                assertTrue("disconnect" in factory.sessions.single().operations)
                assertFalse("forward" in factory.sessions.single().operations)
            }
        }
    }

    @Test
    fun passwordRejectionDoesNotClaimPrivateKeyFailure() {
        val hostKey = "failure-host".toByteArray()
        val factory = RecordingFactory(hostKey, connectFailure = JSchException("Auth fail"))
        SshCredentials(
            password = "wrong-password".toByteArray(),
            hostFingerprint = SshHostKeyFingerprint.sha256(hostKey).toByteArray(),
        ).use { credentials ->
            val failure = assertThrows(SshBackendException::class.java) {
                runBlocking { SshTunnelBackend(factory).start(config(), credentials) }
            }
            assertEquals("ssh_password_rejected", failure.tunnelError.messageKey)
        }
    }

    @Test
    fun discoveryReportsNegotiationFailureInsteadOfForwardFailure() {
        val factory = RecordingFactory("host".toByteArray(), connectFailure = JSchException("Algorithm negotiation fail"))
        val failure = assertThrows(SshBackendException::class.java) {
            runBlocking { SshTunnelBackend(factory).discoverHostKey(config()) }
        }
        assertEquals(TunnelErrorCode.SSH_ALGORITHM_UNSUPPORTED, failure.tunnelError.code)
        assertTrue("disconnect" in factory.sessions.single().operations)
    }

    @Test
    fun mappingsWithTheSameIdentityShareOneSession() = runBlocking {
        val hostKey = "shared-host-key".toByteArray()
        val factory = RecordingFactory(hostKey)
        val backend = SshTunnelBackend(factory)
        val first = backend.start(config(), credentials(hostKey, "password"))
        val second = backend.start(config(localPort = 15433), credentials(hostKey, "password"))

        assertEquals(1, factory.sessions.size)
        val session = factory.sessions.single()
        assertEquals(2, session.operations.count { it == "forward" })
        // One physical connection: one authentication and one keepalive arming for both mappings.
        assertEquals(1, session.operations.count { it == "connect" })
        assertEquals(1, session.operations.count { it == "keepalive" })

        first.stop()
        assertTrue(session.isConnected)
        assertEquals("closeForwarder:15432", session.operations.last())

        second.stop()
        assertFalse(session.isConnected)
        assertEquals("disconnect", session.operations.last())
    }

    @Test
    fun differentCredentialsOrCadenceDoNotShareTheSession() = runBlocking {
        val hostKey = "different-host-key".toByteArray()
        val factory = RecordingFactory(hostKey)
        val backend = SshTunnelBackend(factory)
        val first = backend.start(config(), credentials(hostKey, "one"))
        val second = backend.start(config(localPort = 15433), credentials(hostKey, "two"))
        assertEquals(2, factory.sessions.size)

        val third = backend.start(config(localPort = 15434, keepAlive = 120), credentials(hostKey, "one"))
        assertEquals(3, factory.sessions.size)

        first.stop()
        second.stop()
        third.stop()
    }

    @Test
    fun keepConnectedMemberVetoesStandbyForTheSharedSession() = runBlocking {
        val hostKey = "standby-host-key".toByteArray()
        val factory = RecordingFactory(hostKey)
        val backend = SshTunnelBackend(factory)
        val keep = backend.startWithStandby(config(), { credentials(hostKey, "password") })
        val pinned = backend.startWithStandby(
            config(localPort = 15433, standby = StandbyPolicy.KEEP_CONNECTED),
            { credentials(hostKey, "password") },
        )

        assertEquals(1, factory.sessions.size)
        val session = factory.sessions.single()
        assertTrue("standby:KEEP_CONNECTED" in session.operations)

        keep.stop()
        assertTrue("standby:FOLLOW_GLOBAL" in session.operations)
        pinned.stop()
    }

    @Test
    fun dependentMappingFromAnyMemberKeepsTheSharedSessionAwake() = runBlocking {
        val hostKey = "dependency-host-key".toByteArray()
        val factory = RecordingFactory(hostKey)
        val backend = SshTunnelBackend(factory)
        val first = backend.start(config(), credentials(hostKey, "password"))
        val second = backend.start(config(localPort = 15433), credentials(hostKey, "password"))
        val session = factory.sessions.single()

        first.setDependencyInUse(true)
        second.setDependencyInUse(false)
        assertEquals(1, session.operations.count { it == "dependency:true" })

        first.setDependencyInUse(false)
        assertTrue("dependency:false" in session.operations)

        first.stop()
        second.stop()
    }

    @Test
    fun aLostSharedSessionIsReplacedOnTheNextStart() = runBlocking {
        val hostKey = "lost-host-key".toByteArray()
        val factory = RecordingFactory(hostKey)
        val backend = SshTunnelBackend(factory)
        val first = backend.start(config(), credentials(hostKey, "password"))
        factory.sessions.single().lose()

        val second = backend.start(config(localPort = 15433), credentials(hostKey, "password"))
        assertEquals(2, factory.sessions.size)

        first.stop()
        second.stop()
    }

    private fun credentials(hostKey: ByteArray, password: String) = SshCredentials(
        password = password.toByteArray(),
        hostFingerprint = SshHostKeyFingerprint.sha256(hostKey).toByteArray(),
    )
}

private class RecordingFactory(private val hostKey: ByteArray, private val connectFailure: Exception? = null) : SshSessionFactory {
    val sessions = CopyOnWriteArrayList<RecordingSession>()
    override fun create(username: String, host: String, port: Int): SshSessionHandle =
        RecordingSession(host, hostKey, connectFailure).also(sessions::add)
}

private class RecordingSession(
    private val host: String,
    private val hostKey: ByteArray,
    private val connectFailure: Exception? = null,
) : SshSessionHandle {
    val operations = mutableListOf<String>()
    private var repository: HostKeyRepository? = null
    private val lost = CompletableDeferred<Unit>()
    var bindAddress: String? = null
    override var isConnected: Boolean = false
        private set

    override val connectionLost: Deferred<Unit> get() = lost

    /** Simulates the socket reporting its own close, as a real dropped connection would. */
    fun lose() {
        isConnected = false
        lost.complete(Unit)
    }

    override fun closePortForwarding(port: Int) { operations += "closeForwarder:$port" }
    override fun setDependencyInUse(inUse: Boolean) { operations += "dependency:$inUse" }
    override fun enableStandby(
        policy: RuntimeWorkPolicy,
        credentials: suspend () -> SshCredentials,
        setting: StandbyPolicy,
    ) {
        operations += "standby:$setting"
    }

    override fun setHostKeyRepository(repository: HostKeyRepository) {
        operations += "repository"
        this.repository = repository
    }
    override fun setConfig(key: String, value: String) { operations += "config:$key" }
    override fun setServerAliveInterval(intervalMillis: Int) { operations += "keepalive" }
    override fun addIdentity(name: String, privateKey: ByteArray, passphrase: ByteArray?) { operations += "identity" }
    override fun setPassword(password: ByteArray) { operations += "password" }
    override fun connect(timeoutMillis: Int) {
        operations += "connect"
        connectFailure?.let { throw it }
        if (repository?.check(host, hostKey) != HostKeyRepository.OK) throw JSchException("host rejected")
        isConnected = true
    }
    override fun setPortForwardingL(
        bindAddress: String,
        localPort: Int,
        remoteHost: String,
        remotePort: Int,
    ): Int {
        operations += "forward"
        this.bindAddress = bindAddress
        return localPort
    }
    override fun disconnect() {
        operations += "disconnect"
        isConnected = false
    }
}

private fun config(
    localPort: Int = 15432,
    auth: SshAuthMethod = SshAuthMethod.PASSWORD,
    standby: StandbyPolicy = StandbyPolicy.FOLLOW_GLOBAL,
    keepAlive: Int = 30,
): TunnelConfig = TunnelConfig.empty(
    TunnelKind.SSH,
    "SSH test",
    localPort,
    1L,
).copy(
    standbyPolicy = standby,
    spec = TunnelSpec.Ssh(
        endpoint = EndpointSource.Remote("ssh.example.test", 22),
        identity = SshServerIdentity("ssh.example.test", 22),
        username = "tester",
        authMethod = auth,
        keepAliveSeconds = keepAlive,
        remoteTargetHost = "database.internal",
        remoteTargetPort = 5432,
    ),
)
