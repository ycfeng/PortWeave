package dev.portweave.tunnel.engine.stcp

import dev.portweave.core.data.settings.PowerProfile
import dev.portweave.core.model.EndpointSource
import dev.portweave.core.model.FrpsServerIdentity
import dev.portweave.core.model.StcpWireProtocol
import dev.portweave.core.model.TunnelConfig
import dev.portweave.core.model.TunnelKind
import dev.portweave.core.model.TunnelSpec
import dev.portweave.core.security.CredentialRef
import dev.portweave.tunnel.engine.RuntimeWorkPolicy
import io.github.ycfeng.ocdeck.frpcstcpvisitor.KotlinFrpcStcpVisitorClient
import java.math.BigInteger
import java.net.ServerSocket
import java.net.Socket
import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyPairGenerator
import java.security.MessageDigest
import java.util.Base64
import java.util.Date
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.bouncycastle.asn1.x500.X500Name
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Assume.assumeTrue
import org.junit.Test

/** Run via :tunnel-engine:stcpStandbyInteropTest, which first provisions and verifies the pinned binaries. */
class FrpcStandbyInteropTest {
    private fun writeText(path: Path, value: String) { path.toFile().writeText(value) }
    @Test fun officialFrpPreservesAnOpenClientAndResumesConcurrentClientsOnTheSameLocalPort() = runBlocking<Unit> {
        val binaries = System.getProperty("portweave.frp.bin")
        assumeTrue("Use stcpStandbyInteropTest for the official-frp test", binaries != null)
        val binaryRoot = requireNotNull(binaries)
        val temp = Files.createTempDirectory("portweave-standby-interop-")
        val processes = mutableListOf<Process>()
        val echo = EchoRemote(0)
        try {
            val key = KeyPairGenerator.getInstance("RSA").apply { initialize(2048) }.generateKeyPair()
            val name = X500Name("CN=localhost")
            val cert = JcaX509v3CertificateBuilder(name, BigInteger.ONE, Date(0), Date(4_102_444_800_000L), name, key.public)
                .addExtension(org.bouncycastle.asn1.x509.Extension.subjectAlternativeName, false,
                    org.bouncycastle.asn1.x509.GeneralNames(arrayOf(
                        org.bouncycastle.asn1.x509.GeneralName(org.bouncycastle.asn1.x509.GeneralName.dNSName, "localhost"),
                        org.bouncycastle.asn1.x509.GeneralName(org.bouncycastle.asn1.x509.GeneralName.iPAddress, "127.0.0.1"),
                    )))
                .build(JcaContentSignerBuilder("SHA256withRSA").build(key.private)).encoded
            fun pem(label: String, bytes: ByteArray) = "-----BEGIN $label-----\n" +
                Base64.getMimeEncoder(64, "\n".toByteArray()).encodeToString(bytes) + "\n-----END $label-----\n"
            writeText(temp.resolve("cert.pem"), pem("CERTIFICATE", cert))
            writeText(temp.resolve("key.pem"), pem("PRIVATE KEY", key.private.encoded))
            val port = ServerSocket(0).use { it.localPort }
            writeText(temp.resolve("frps.toml"), """
                bindAddr = "127.0.0.1"
                bindPort = $port
                auth.token = "standby-test-token"
                transport.tls.force = true
                transport.tls.certFile = "cert.pem"
                transport.tls.keyFile = "key.pem"
            """.trimIndent())
            writeText(temp.resolve("frpc.toml"), """
                user = "provider"
                serverAddr = "127.0.0.1"
                serverPort = $port
                auth.token = "standby-test-token"
                transport.wireProtocol = "v2"
                transport.tls.enable = true
                transport.tls.disableCustomTLSFirstByte = true
                [[proxies]]
                name = "standby"
                type = "stcp"
                secretKey = "standby-test-secret"
                localIP = "127.0.0.1"
                localPort = ${echo.localEndpoint.port}
                allowUsers = ["visitor"]
            """.trimIndent())
            fun start(role: String, config: String) {
                val suffix = if (System.getProperty("os.name").orEmpty().lowercase().contains("win")) ".exe" else ""
                processes += ProcessBuilder(Path.of(binaryRoot, role + suffix).toString(), "-c", config)
                    .directory(temp.toFile()).redirectErrorStream(true).redirectOutput(temp.resolve("$role.log").toFile()).start()
            }
            start("frps", "frps.toml")
            withTimeout(10_000L) {
                while (runCatching { Socket("127.0.0.1", port).use { } }.isFailure) delay(30L)
            }
            start("frpc", "frpc.toml")
            withTimeout(10_000L) {
                while (!temp.resolve("frpc.log").toFile().readText().contains("start proxy success")) delay(30L)
            }
            val config = TunnelConfig.empty(TunnelKind.STCP, "standby", ServerSocket(0).use { it.localPort }).copy(
                spec = TunnelSpec.Stcp(
                    endpoint = EndpointSource.Remote("127.0.0.1", port),
                    identity = FrpsServerIdentity("localhost", port),
                    user = "visitor", serverUser = "provider", serverName = "standby",
                    secretKeyRef = CredentialRef(UUID.randomUUID()), wireProtocol = StcpWireProtocol.V2,
                    tlsLeafPinSha256 = MessageDigest.getInstance("SHA-256").digest(cert).joinToString("") { "%02x".format(it) },
                ),
            )
            val policy = RuntimeWorkPolicy().apply { profile.value = PowerProfile.SAVER; standbyAfterIdleMillis = 200L }
            val backend = FrpcStcpBackend({ KotlinFrpcStcpVisitorClient() }, workPolicy = policy)
            var loads = 0
            val handle = backend.startWithStandby(config) {
                loads++
                StcpCredentials("standby-test-token".toByteArray(), "standby-test-secret".toByteArray())
            }
            try {
                fun exchange(socket: Socket, value: Int) {
                    socket.soTimeout = 10_000
                    socket.getOutputStream().write(value)
                    assertEquals(value, socket.getInputStream().read())
                }
                Socket("127.0.0.1", config.localPort).use { client ->
                    exchange(client, 71)
                    delay(700L)
                    assertFalse(handle.standby.value)
                    exchange(client, 72)
                }
                withTimeout(10_000L) { handle.standby.first { it } }
                val before = loads
                val resumeDurations = mutableListOf<Long>()
                var resumeStarted = System.nanoTime()
                (1..8).map { value -> async(Dispatchers.IO) {
                    Socket("127.0.0.1", config.localPort).use { exchange(it, value) }
                } }.awaitAll()
                resumeDurations += (System.nanoTime() - resumeStarted) / 1_000_000L
                assertEquals(before + 1, loads)
                assertTrue(handle.isConnected)
                withTimeout(10_000L) { handle.standby.first { it } }
                repeat(19) {
                    resumeStarted = System.nanoTime()
                    Socket("127.0.0.1", config.localPort).use { exchange(it, 42) }
                    resumeDurations += (System.nanoTime() - resumeStarted) / 1_000_000L
                    withTimeout(10_000L) { handle.standby.first { it } }
                }
                val p95 = resumeDurations.sorted()[18]
                println("STCP standby: 20 resume cycles, local resume P95=$p95 ms")
                assertTrue("Local resume P95 exceeded 3 seconds", p95 <= 3_000L)
                assertEquals(20L, policy.counters.snapshot()["stcpStandbyResumes"])
            } finally { handle.stop() }
        } finally {
            echo.stop()
            processes.asReversed().forEach { process ->
                process.destroy()
                if (!process.waitFor(5, TimeUnit.SECONDS)) { process.destroyForcibly(); process.waitFor(5, TimeUnit.SECONDS) }
            }
            check(temp.toAbsolutePath().normalize().startsWith(Path.of(System.getProperty("java.io.tmpdir")).toAbsolutePath().normalize()))
            temp.toFile().deleteRecursively()
        }
    }
}
