package dev.portweave.tunnel.engine

import dev.portweave.core.data.settings.PowerProfile
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withTimeoutOrNull

/** Shares conservative network learning while each physical connection owns its activity and pending probe. */
class HeartbeatCoordinator internal constructor(
    private val policy: RuntimeWorkPolicy,
    private val nowMillis: () -> Long = { System.nanoTime() / 1_000_000L },
) {
    private class Memory(
        var level: Int,
        var ceiling: Int = Ladder.lastIndex,
        var successes: Int = 0,
        var version: Long = 0,
        var nextSampleAtMillis: Long = Long.MIN_VALUE,
    )

    internal data class Context(
        val network: Long?,
        val generation: Long,
        val profile: PowerProfile,
        val visible: Boolean,
    ) {
        val adaptive: Boolean get() = profile != PowerProfile.REALTIME && !visible
    }

    class Probe internal constructor(
        internal val context: Context,
        internal val version: Long,
        internal val level: Int,
        internal val sentAtMillis: Long,
        internal val quiet: Boolean,
        internal val punctual: Boolean,
    )

    private val memories = object : LinkedHashMap<Long?, Memory>(8, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Long?, Memory>?) = size > MaximumNetworks
    }

    fun intervalMillis(configuredMillis: Long): Long = synchronized(this) {
        require(configuredMillis > 0)
        val context = context()
        if (context.adaptive) maxOf(configuredMillis, Ladder[memory(context).level]) else configuredMillis
    }

    fun newConnection(onTrafficSkipped: () -> Unit = {}): Connection = Connection(onTrafficSkipped)

    /** Only successful inbound reads postpone liveness checks; outbound traffic only disqualifies idle learning. */
    inner class Connection internal constructor(private val onTrafficSkipped: () -> Unit) {
        private var receivedAtMillis = nowMillis()
        private var sentAtMillis = receivedAtMillis
        private var learningContext = context()
        private var contextSinceMillis = receivedAtMillis
        private var pending: Probe? = null

        @Synchronized fun onReceived() { receivedAtMillis = nowMillis() }
        @Synchronized fun onSent() { sentAtMillis = nowMillis() }

        /**
         * Rechecks activity at the silence deadline rather than creating per-packet timers. Policy changes recompute
         * the deadline. Alignment adds at most [AlignmentMillis] and never sends early. A late coroutine sends one
         * probe without catching up missed beats, and its result does not teach from a device-sleep delay.
         */
        suspend fun awaitProbe(configuredMillis: Long, onInterval: (Long) -> Unit = {}): Probe {
            while (true) {
                val context = context()
                synchronized(this) {
                    if (learningContext != context) {
                        learningContext = context
                        contextSinceMillis = nowMillis()
                    }
                }
                val interval = intervalMillis(configuredMillis)
                onInterval(interval)
                val received = synchronized(this) { receivedAtMillis }
                val deadline = align(received + interval)
                val wait = deadline - nowMillis()
                if (wait > 0) {
                    withTimeoutOrNull(wait) {
                        combine(policy.visible, policy.profile, policy.networkKey, policy.networkChanges) { _, _, _, _ ->
                            context()
                        }.first { it != context }
                    }
                    if (synchronized(this) { receivedAtMillis != received }) onTrafficSkipped()
                    continue
                }
                if (context != context()) continue
                val probe = synchronized(this@HeartbeatCoordinator) {
                    val memory = memory(context)
                    synchronized(this) activity@{
                        // A reader may have made progress after the deadline was calculated.
                        if (receivedAtMillis != received) return@activity null
                        val now = nowMillis()
                        Probe(
                            context = context,
                            version = memory.version,
                            level = memory.level,
                            sentAtMillis = now,
                            quiet = now - maxOf(receivedAtMillis, sentAtMillis, contextSinceMillis) >= interval,
                            punctual = now - deadline <= MaximumLearningDelayMillis,
                        ).also { pending = it }
                    }
                }
                if (probe != null) return probe
            }
        }

        fun onResult(probe: Probe, answered: Boolean) {
            synchronized(this) {
                if (pending !== probe) return
                pending = null
            }
            learn(probe, answered)
        }
    }

    @Synchronized private fun learn(probe: Probe, answered: Boolean) {
        if (!probe.quiet || !probe.context.adaptive || probe.context != context()) return
        val memory = memory(probe.context)
        if (answered) {
            if (probe.version != memory.version || probe.level != memory.level) return
            // Several tunnels answering in one round count as one sample, rather than promoting each other.
            if (probe.sentAtMillis < memory.nextSampleAtMillis) return
            // A late answer still proves the peer held the session for at least the interval plus the delay, so
            // it is a valid promotion sample even when the device slept through the deadline.
            if (!probe.punctual) policy.counters.increment("heartbeatLateSamples")
            memory.nextSampleAtMillis = probe.sentAtMillis + Ladder[memory.level]
            memory.successes += 1
            val promoteAfter = if (probe.context.profile == PowerProfile.SAVER) 2 else 4
            if (memory.successes >= promoteAfter && memory.level < memory.ceiling) {
                memory.level += 1
                memory.successes = 0
                memory.version += 1
                policy.counters.increment("heartbeatPromotions")
            }
        } else {
            // A timeout only describes the path when the probe went out on schedule. After a device sleep the
            // radio may still be waking up; capping the network for that would pin it to the shortest interval,
            // which is exactly the behaviour this ladder exists to avoid.
            if (!probe.punctual) {
                policy.counters.increment("heartbeatLateTimeouts")
                return
            }
            // A slower failed probe from this network still constrains a promotion won by another connection.
            memory.ceiling = minOf(memory.ceiling, (probe.level - 1).coerceAtLeast(0))
            memory.level = minOf(memory.level, memory.ceiling)
            memory.successes = 0
            memory.version += 1
            policy.counters.increment("heartbeatDemotions")
        }
    }

    private fun context() = Context(policy.networkKey.value, policy.networkChanges.value, policy.profile.value, policy.visible.value)

    private fun memory(context: Context): Memory = memories.getOrPut(context.network) {
        Memory(level = if (context.profile == PowerProfile.SAVER) 1 else 0)
    }

    private fun align(deadlineMillis: Long): Long = deadlineMillis + Math.floorMod(-deadlineMillis, AlignmentMillis)

    companion object {
        val Ladder = longArrayOf(60_000L, 90_000L, 120_000L, 180_000L, 240_000L)
        const val AlignmentMillis = 1_000L
        private const val MaximumLearningDelayMillis = 5_000L
        private const val MaximumNetworks = 8
    }
}
