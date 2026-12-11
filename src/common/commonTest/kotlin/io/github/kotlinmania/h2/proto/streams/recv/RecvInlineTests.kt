// port-lint: tests proto/streams/recv.rs
package io.github.kotlinmania.h2.proto.streams.recv

import io.github.kotlinmania.h2.frame.headers.PushPromiseHeaderError
import io.github.kotlinmania.h2.frame.settings.DEFAULT_INITIAL_WINDOW_SIZE
import io.github.kotlinmania.h2.proto.DEFAULT_DATA_FRAME_BUDGET
import io.github.kotlinmania.h2.proto.connection.DataFrameBudget
import io.github.kotlinmania.h2.proto.peer.Dyn
import io.github.kotlinmania.h2.proto.streams.Config
import io.github.kotlinmania.h2.proto.streams.counts.Counts
import io.github.kotlinmania.h2.proto.streams.peer.PollMessage
import io.github.kotlinmania.h2.proto.streams.store.Store
import io.github.kotlinmania.h2.proto.streams.stream.Stream
import io.github.kotlinmania.h2.share.StreamId
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts

public class RecvInlineTests {
    @kotlin.test.Test
    public fun clearRecvBufferCapsCapacityBeforeOverflow() {
        val FRAME_LEN: Int = 1 shl 20
        val FRAME_COUNT: Int = (UInt.MAX_VALUE.toInt() / FRAME_LEN) + 1
        val config = Config(initialMaxSendStreams = 0, localMaxBufferSize = 0, localNextStreamId = 2.into(), localPushEnabled = false, extendedConnectProtocolEnabled = false, localResetDuration = Duration.ZERO, localResetMax = 0, remoteResetMax = 0, remoteInitWindowSz = DEFAULT_INITIAL_WINDOW_SIZE, remoteMaxInitiated = null, localMaxErrorResetStreams = null, dataFrameBudget = DataFrameBudget.Configured(DEFAULT_DATA_FRAME_BUDGET))
        val recv = Recv.new(peer.Dyn.Server, config)
        val store = Store.new()
        val stream = store.insert(StreamId.from(1u), Stream.new(StreamId.from(1u), 0u, DEFAULT_INITIAL_WINDOW_SIZE))
        val data = Bytes.from(Vec.fromElem(0u.toUByte(), FRAME_LEN, PrimitiveLayouts.U8))
        for (unused in 0 until FRAME_COUNT) {
            stream.pendingRecv.pushBack(recv.buffer, Event.Data(DataEvent(payload = data.clone(), isBudgeted = true)))
        }
        stream.inFlightRecvData = DEFAULT_INITIAL_WINDOW_SIZE
        recv.inFlightData = DEFAULT_INITIAL_WINDOW_SIZE
        val counts = Counts.new(peer.Dyn.Server, config)
        recv.clearRecvBuffer(stream.deref(), null, counts)
        check(stream.pendingRecv.isEmpty())
        check(stream.inFlightRecvData == 0)
        check(recv.inFlightData == 0u)
    }
}
