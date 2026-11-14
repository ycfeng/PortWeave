package io.github.ycfeng.ocdeck.frpcstcpvisitor.internal.yamux

import io.github.ycfeng.ocdeck.frpcstcpvisitor.FrpcKeepAliveScheduler
import java.io.IOException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

@OptIn(ExperimentalCoroutinesApi::class)
class YamuxKeepAliveActivityTest {
    @Test fun trafficAndServerPingsReachTheTransportObserverWhileTheHostDefersClientProbes() = runTest {
        val root = RecordingScheduler()
        val transport = YamuxTestTransport()
        val session = createYamuxClientSession(transport, backgroundScope, YamuxConfig(keepAliveScheduler = root))
        runCurrent()
        val observer = root.transports.single()
        val stream = session.openStream()
        transport.feed(yamuxFrameBytes(YamuxFrameType.WINDOW_UPDATE, YamuxFlags.ACK, stream.streamId))
        transport.feed(yamuxFrameBytes(
            YamuxFrameType.DATA,
            streamId = stream.streamId,
            length = 4,
            body = byteArrayOf(1, 2, 3, 4),
        ), chunkSizes = listOf(2))
        transport.feed(yamuxFrameBytes(YamuxFrameType.PING, YamuxFlags.SYN, length = 91L))
        runCurrent()
        advanceTimeBy(120_000L)
        runCurrent()
        val frames = parseYamuxTrace(transport.writtenBytes())
        // Mandatory server-ping acknowledgement is sent even while the host suppresses its own keepalive.
        assertTrue(frames.any { it.header == YamuxFrameHeader(YamuxFrameType.PING, YamuxFlags.ACK, 0L, 91L) })
        assertFalse(frames.any { it.header.type == YamuxFrameType.PING && it.header.flags == YamuxFlags.SYN })
        assertTrue(observer.reads > 3)
        assertTrue(observer.writes >= 2)
        assertEquals(0, root.reads)
        assertEquals(0, root.writes)
        assertEquals(0, observer.keepAlivesSent)
        session.close()
        session.awaitTermination()
    }

    @Test fun onlyAWrittenProbeAndItsMatchingAckAreReportedAndEofIsNeverActivity() = runTest {
        val root = RecordingScheduler()
        val transport = YamuxTestTransport()
        val session = createYamuxClientSession(transport, backgroundScope, YamuxConfig(keepAliveScheduler = root))
        runCurrent()
        val observer = root.transports.single()
        observer.release.trySend(Unit).getOrThrow()
        runCurrent()
        val ping = parseYamuxTrace(transport.writtenBytes()).single().header
        assertEquals(YamuxFrameType.PING, ping.type)
        assertEquals(1, observer.keepAlivesSent)
        transport.feed(yamuxFrameBytes(YamuxFrameType.PING, YamuxFlags.ACK, length = ping.length + 1))
        runCurrent()
        assertTrue(observer.results.isEmpty())
        transport.feed(yamuxFrameBytes(YamuxFrameType.PING, YamuxFlags.ACK, length = ping.length))
        runCurrent()
        assertEquals(listOf(true), observer.results)
        val reads = observer.reads
        transport.finishInput()
        runCurrent()
        assertTrue(runCatching { session.awaitTermination() }.exceptionOrNull() is YamuxTransportFailure)
        assertEquals(reads, observer.reads)
        assertEquals(0, session.diagnostics().activeChildJobs)
    }

    @Test fun twoSessionsCreatedFromOneHostHookHaveSeparatePhysicalObservers() = runTest {
        val root = RecordingScheduler()
        val firstTransport = YamuxTestTransport()
        val secondTransport = YamuxTestTransport()
        val config = YamuxConfig(keepAliveScheduler = root)
        val first = createYamuxClientSession(firstTransport, backgroundScope, config)
        val second = createYamuxClientSession(secondTransport, backgroundScope, config)
        runCurrent()
        assertEquals(2, root.transports.size)
        firstTransport.feed(yamuxFrameBytes(YamuxFrameType.PING, YamuxFlags.SYN, length = 7))
        runCurrent()
        assertTrue(root.transports[0].reads > 0)
        assertTrue(root.transports[0].writes > 0)
        assertEquals(0, root.transports[1].reads)
        assertEquals(0, root.transports[1].writes)
        first.close()
        second.close()
        first.awaitTermination()
        second.awaitTermination()
    }

    @Test fun aFailedPhysicalWriteIsNotReportedAsSuccessfulTrafficOrASentKeepalive() = runTest {
        val root = RecordingScheduler()
        val transport = YamuxTestTransport(writeFailure = IOException("closed"))
        val session = createYamuxClientSession(transport, backgroundScope, YamuxConfig(keepAliveScheduler = root))
        runCurrent()
        val observer = root.transports.single()
        observer.release.trySend(Unit).getOrThrow()
        runCurrent()
        assertTrue(runCatching { session.awaitTermination() }.isFailure)
        assertEquals(0, observer.writes)
        assertEquals(0, observer.keepAlivesSent)
        assertEquals(0, session.diagnostics().activeChildJobs)
    }

    private class RecordingScheduler : FrpcKeepAliveScheduler {
        val transports = mutableListOf<RecordingScheduler>()
        val release = Channel<Unit>(Channel.UNLIMITED)
        var reads = 0
        var writes = 0
        var keepAlivesSent = 0
        val results = mutableListOf<Boolean>()
        override fun forTransport(): FrpcKeepAliveScheduler = RecordingScheduler().also { transports += it }
        override fun onReceived() { reads++ }
        override fun onSent() { writes++ }
        override suspend fun awaitNextKeepAlive(defaultIntervalMillis: Long) { release.receive() }
        override fun onKeepAliveSent() { keepAlivesSent++ }
        override fun onKeepAliveResult(answered: Boolean) { results += answered }
    }
}
