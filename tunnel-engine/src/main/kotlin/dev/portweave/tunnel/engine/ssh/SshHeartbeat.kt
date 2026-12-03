package dev.portweave.tunnel.engine.ssh

import dev.portweave.tunnel.engine.HeartbeatCoordinator
import dev.portweave.tunnel.engine.RuntimeWorkCounters
import kotlinx.coroutines.CancellationException

/** What [SshHeartbeat] needs from a live SSH session. */
internal interface SshKeepAliveTransport {
    val isConnected: Boolean
    fun observeActivity(onReceived: () -> Unit, onSent: () -> Unit)
    /** Monotonic count of successful, nonempty reads; EOF never proves liveness. */
    fun readMark(): Long
    suspend fun awaitReadAfter(mark: Long, timeoutMillis: Long): Boolean
    fun sendKeepAlive()
    /** JSch's own keepalive stays armed as a backstop in case this driver stops; it only fires after silence. */
    fun setBackstopIntervalMillis(intervalMillis: Int)
    fun declareDead()
}

/**
 * Drives SSH keepalives from [HeartbeatCoordinator] instead of JSch's per-session timer, so beats are aligned across
 * tunnels and stretched in the background. A keepalive that gets no reply within [replyTimeoutMillis] ends the
 * session the same way JSch's own keepalive exhaustion would.
 */
internal class SshHeartbeat(
    private val transport: SshKeepAliveTransport,
    private val coordinator: HeartbeatCoordinator,
    private val configuredMillis: Long,
    private val counters: RuntimeWorkCounters,
) {
    private val replyTimeoutMillis = configuredMillis.coerceIn(MinimumReplyTimeoutMillis, MaximumReplyTimeoutMillis)

    suspend fun run() {
        val connection = coordinator.newConnection { counters.increment("sshKeepAlivesSkipped") }
        transport.observeActivity(connection::onReceived, connection::onSent)
        var backstop = -1
        try {
            while (transport.isConnected) {
                val probe = connection.awaitProbe(configuredMillis) { interval ->
                    val nextBackstop = backstopIntervalMillis(interval, configuredMillis)
                    if (nextBackstop != backstop) {
                        transport.setBackstopIntervalMillis(nextBackstop)
                        backstop = nextBackstop
                    }
                }
                if (!transport.isConnected) return
                val mark = transport.readMark()
                try {
                    transport.sendKeepAlive()
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (_: Exception) {
                    transport.declareDead()
                    return
                }
                counters.increment("sshKeepAlivesSent")
                if (transport.awaitReadAfter(mark, replyTimeoutMillis)) {
                    connection.onResult(probe, answered = true)
                } else {
                    if (!transport.isConnected) return
                    counters.increment("sshKeepAliveTimeouts")
                    connection.onResult(probe, answered = false)
                    transport.declareDead()
                    return
                }
            }
        } finally {
            transport.observeActivity({}, {})
        }
    }

    companion object {
        private const val MinimumReplyTimeoutMillis = 5_000L
        private const val MaximumReplyTimeoutMillis = 30_000L
        private const val BackstopSlackMillis = 5_000L

        fun backstopIntervalMillis(intervalMillis: Long, configuredMillis: Long): Int =
            (intervalMillis + HeartbeatCoordinator.MaximumAlignmentMillis +
                configuredMillis.coerceIn(MinimumReplyTimeoutMillis, MaximumReplyTimeoutMillis) + BackstopSlackMillis)
                .coerceAtMost(Int.MAX_VALUE.toLong()).toInt()
    }
}
