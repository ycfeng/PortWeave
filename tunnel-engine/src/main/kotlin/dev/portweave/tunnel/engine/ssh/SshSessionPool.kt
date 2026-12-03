package dev.portweave.tunnel.engine.ssh

import dev.portweave.core.model.SshAuthMethod
import dev.portweave.core.model.StandbyPolicy
import dev.portweave.tunnel.engine.RuntimeWorkPolicy
import dev.portweave.tunnel.engine.TunnelError
import dev.portweave.tunnel.engine.TunnelErrorCode
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.concurrent.atomic.AtomicBoolean
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import kotlinx.coroutines.CompletableDeferred

/**
 * Identity of one SSH server session. Every field must match before two mappings share a session: the server, the
 * account, how it authenticates, the exact credential material, the pinned host key and the keepalive cadence.
 * Sharing across different keepalive cadences would silently give one mapping the other's liveness guarantee.
 */
internal data class SshSessionKey(
    val host: String,
    val port: Int,
    val username: String,
    val authMethod: SshAuthMethod,
    val keepAliveSeconds: Int,
    val secretDigest: String,
    val hostKeyDigest: String,
)

internal object SshSessionIdentity {
    private val processKey = ByteArray(32).also { SecureRandom().nextBytes(it) }

    /**
     * Process-scoped HMAC over the authentication material, so the pool key never holds a plain hash of a password
     * or private key and the digest dies with the process.
     */
    fun secretDigest(credentials: SshCredentials): String {
        val mac = Mac.getInstance("HmacSHA256").apply { init(SecretKeySpec(processKey, "HmacSHA256")) }
        credentials.password?.let { mac.update(0); mac.update(it) }
        credentials.privateKey?.let { mac.update(1); mac.update(it) }
        credentials.passphrase?.let { mac.update(2); mac.update(it) }
        return mac.doFinal().toHex()
    }

    fun hostKeyDigest(credentials: SshCredentials): String =
        MessageDigest.getInstance("SHA-256").digest(credentials.hostFingerprint).toHex()

    private fun ByteArray.toHex(): String = joinToString("") { "%02x".format(it.toInt() and 0xff) }
}

/** How a [SshBackendHandle] relates to the session it borrows. */
internal interface SessionAttachment {
    val handle: SshSessionHandle

    /** Closes this mapping's listener and gives the session back; the last owner disconnects it. */
    fun close(port: Int)

    fun setDependencyInUse(inUse: Boolean)

    fun enableStandby(credentials: suspend () -> SshCredentials, setting: StandbyPolicy)
}

/** A handle that owns its session outright: the unshared path and the seams unit tests build on. */
internal class SoloAttachment(
    override val handle: SshSessionHandle,
    private val policy: RuntimeWorkPolicy,
) : SessionAttachment {
    override fun close(port: Int) {
        handle.closePortForwarding(port)
        runCatching { handle.disconnect() }
    }

    override fun setDependencyInUse(inUse: Boolean) = handle.setDependencyInUse(inUse)

    override fun enableStandby(credentials: suspend () -> SshCredentials, setting: StandbyPolicy) =
        handle.enableStandby(policy, credentials, setting)
}

/**
 * Reference-counted SSH sessions shared by mappings that reach the same server with the same credentials and
 * keepalive cadence. One session means one keepalive stream, so one radio wakeup per beat instead of one per
 * mapping; each mapping still owns its loopback listener and forwarder and only gives up the session when it stops.
 *
 * A member's standby policy is aggregated: an explicit "keep connected" mapping vetoes parking, an explicit "idle
 * standby" mapping can park a session that the global profile would keep open, and any member with a dependent
 * mapping in use blocks parking. The session-wide active-connection count already means "no client on any mapping",
 * which is exactly the condition for parking a shared session.
 */
internal class SshSessionPool {
    internal class Member(var setting: StandbyPolicy = StandbyPolicy.FOLLOW_GLOBAL) {
        var dependencyInUse = false
    }

    internal class Slot(val key: SshSessionKey) {
        val ready = CompletableDeferred<SshSessionHandle>()
        @Volatile var handle: SshSessionHandle? = null
        var policy: RuntimeWorkPolicy? = null
        var refs = 0
        var nextToken = 0L
        var loader: (suspend () -> SshCredentials)? = null
        val members = LinkedHashMap<Long, Member>()
        var appliedStandby: StandbyPolicy? = null
        var appliedDependency = false
    }

    internal class Lease internal constructor(
        private val pool: SshSessionPool,
        internal val slot: Slot,
        internal val token: Long,
        override val handle: SshSessionHandle,
    ) : SessionAttachment {
        private val released = AtomicBoolean(false)

        override fun close(port: Int) {
            handle.closePortForwarding(port)
            release()
        }

        override fun setDependencyInUse(inUse: Boolean) = pool.setDependency(this, inUse)

        override fun enableStandby(credentials: suspend () -> SshCredentials, setting: StandbyPolicy) =
            pool.enableStandby(this, credentials, setting)

        internal fun release() {
            if (released.compareAndSet(false, true)) pool.release(this)
        }
    }

    private val lock = Any()
    private val slots = HashMap<SshSessionKey, Slot>()

    /** Joins a live session for [key] or creates one; concurrent callers wait for the same connection attempt. */
    suspend fun acquire(
        key: SshSessionKey,
        policy: RuntimeWorkPolicy,
        connect: suspend () -> SshSessionHandle,
    ): Lease {
        repeat(MaximumAttachAttempts) {
            val decision = decide(key, policy)
            val handle = if (decision.creator) create(decision.slot, connect) else decision.slot.ready.await()
            val lease = register(key, decision.slot, handle)
            if (lease != null) {
                policy.counters.increment(if (decision.creator) "sshSessionsCreated" else "sshSessionJoins")
                return lease
            }
        }
        throw SshBackendException(
            TunnelError(TunnelErrorCode.SSH_FORWARD_FAILED, true, "ssh_session_unavailable"),
        )
    }

    private class Decision(val slot: Slot, val creator: Boolean)

    private fun decide(key: SshSessionKey, policy: RuntimeWorkPolicy): Decision = synchronized(lock) {
        val candidate = slots[key]
        val established = candidate?.handle
        // A slot whose connection attempt is still running must be waited on, not replaced.
        val pending = candidate != null && established == null && !candidate.ready.isCompleted
        if (candidate != null && (pending || established?.connectionLost?.isCompleted != true)) {
            Decision(candidate, creator = false)
        } else {
            if (candidate != null) slots.remove(key)
            val slot = Slot(key).also {
                it.policy = policy
                slots[key] = it
            }
            Decision(slot, creator = true)
        }
    }

    private suspend fun create(slot: Slot, factory: suspend () -> SshSessionHandle): SshSessionHandle {
        try {
            val handle = factory()
            synchronized(lock) {
                slot.handle = handle
                handle.connectionLost?.invokeOnCompletion { forget(slot) }
                slot.ready.complete(handle)
            }
            return handle
        } catch (failure: Throwable) {
            synchronized(lock) {
                if (slots[slot.key] === slot) slots.remove(slot.key)
                slot.ready.completeExceptionally(failure)
            }
            throw failure
        }
    }

    private fun register(key: SshSessionKey, slot: Slot, handle: SshSessionHandle): Lease? =
        synchronized(lock) {
            if (slots[key] !== slot) return@synchronized null
            if (handle.connectionLost?.isCompleted == true) return@synchronized null
            slot.refs += 1
            val token = slot.nextToken++
            slot.members[token] = Member()
            Lease(this, slot, token, handle)
        }

    private fun forget(slot: Slot) = synchronized(lock) {
        if (slots[slot.key] === slot) slots.remove(slot.key)
    }

    internal fun release(lease: Lease) {
        val outcome = synchronized(lock) {
            val slot = lease.slot
            if (slot.members.remove(lease.token) == null) return
            slot.refs -= 1
            if (slot.refs <= 0) {
                if (slots[slot.key] === slot) slots.remove(slot.key)
                true to slot.handle
            } else {
                false to null
            }
        }
        if (outcome.first) {
            outcome.second?.let { runCatching { it.disconnect() } }
            return
        }
        refreshDependency(lease.slot)
        refreshStandby(lease.slot)
    }

    internal fun setDependency(lease: Lease, inUse: Boolean) {
        var apply: Boolean? = null
        synchronized(lock) {
            val slot = lease.slot
            val member = slot.members[lease.token] ?: return
            member.dependencyInUse = inUse
            val any = slot.members.values.any { it.dependencyInUse }
            if (any != slot.appliedDependency) {
                slot.appliedDependency = any
                apply = any
            }
        }
        apply?.let { lease.handle.setDependencyInUse(it) }
    }

    internal fun enableStandby(lease: Lease, credentials: suspend () -> SshCredentials, setting: StandbyPolicy) {
        var apply: StandbyPolicy? = null
        var policy: RuntimeWorkPolicy? = null
        synchronized(lock) {
            val slot = lease.slot
            val member = slot.members[lease.token] ?: return
            member.setting = setting
            slot.loader = credentials
            val effective = effectiveStandby(slot)
            if (effective != slot.appliedStandby) {
                slot.appliedStandby = effective
                policy = slot.policy
                apply = effective
            }
        }
        val target = apply ?: return
        lease.handle.enableStandby(policy ?: RuntimeWorkPolicy(), credentials, target)
    }

    /** A member leaving can relax a veto, so the survivor's session may start parking again. */
    private fun refreshStandby(slot: Slot) {
        var apply: StandbyPolicy? = null
        var loader: (suspend () -> SshCredentials)? = null
        var policy: RuntimeWorkPolicy? = null
        synchronized(lock) {
            // Without a credentials loader the session cannot reopen after parking, so record nothing: a later
            // standby member must still be able to enable it.
            val reopen = slot.loader ?: return
            val effective = effectiveStandby(slot)
            if (effective == slot.appliedStandby) return
            slot.appliedStandby = effective
            apply = effective
            loader = reopen
            policy = slot.policy
        }
        val target = apply ?: return
        slot.handle?.enableStandby(policy ?: RuntimeWorkPolicy(), loader ?: return, target)
    }

    private companion object {
        const val MaximumAttachAttempts = 3
    }

    private fun refreshDependency(slot: Slot) {
        var apply: Boolean? = null
        synchronized(lock) {
            val any = slot.members.values.any { it.dependencyInUse }
            if (any != slot.appliedDependency) {
                slot.appliedDependency = any
                apply = any
            }
        }
        apply?.let { slot.handle?.setDependencyInUse(it) }
    }

    /** An explicit "keep connected" vetoes parking; otherwise the most permissive explicit choice wins. */
    internal fun effectiveStandby(slot: Slot): StandbyPolicy = when {
        slot.members.values.any { it.setting == StandbyPolicy.KEEP_CONNECTED } -> StandbyPolicy.KEEP_CONNECTED
        slot.members.values.any { it.setting == StandbyPolicy.IDLE_STANDBY } -> StandbyPolicy.IDLE_STANDBY
        else -> StandbyPolicy.FOLLOW_GLOBAL
    }
}
