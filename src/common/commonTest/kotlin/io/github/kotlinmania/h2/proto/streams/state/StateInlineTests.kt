// port-lint: tests proto/streams/state.rs
package io.github.kotlinmania.h2.proto.streams.state

import io.github.kotlinmania.h2.frame.headers.Pseudo
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.frame.reset.Reset
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.h2.proto.error.Error
import io.github.kotlinmania.h2.proto.streams.send.PollReset
import io.github.kotlinmania.h2.proto.streams.state.Inner.*
import io.github.kotlinmania.h2.proto.streams.state.Peer.*
import io.github.kotlinmania.http.header.map.HeaderMap

internal fun halfClosedRemote(): State {
    val state = State.default()
    state.sendOpen(false).unwrap()
    val headers = io.github.kotlinmania.h2.frame.headers.Headers.new(StreamId.from(1u), Pseudo.default(), HeaderMap.new())
    headers.setEndStream()
    state.recvOpen(headers).unwrap()
    check(state.isRecvEndStream())
    return state
}

public class StateInlineTests {
    @kotlin.test.Test
    public fun recvResetPreservesReceivedEndStream() {
        val streamId = StreamId.from(1u)
        val state = State.default()
        state.sendOpen(false).unwrap()
        val headers = io.github.kotlinmania.h2.frame.headers.Headers.new(streamId, Pseudo.default(), HeaderMap.new())
        headers.setEndStream()
        state.recvOpen(headers).unwrap()
        check(state.isRecvEndStream())
        state.recvReset(io.github.kotlinmania.h2.frame.reset.Reset.new(streamId, Reason.NO_ERROR), true)
        check(state.isRecvEndStream())
        check(state.ensureRecvOpen().unwrap() == false)
        check(state.ensureReason(PollReset.Streaming).unwrap() == Reason.NO_ERROR)
    }

    @kotlin.test.Test
    public fun handleErrorPreservesReceivedEndStream() {
        val state = halfClosedRemote()
        state.handleError(Error.libraryGoAway(Reason.INTERNAL_ERROR))
        check(state.isRecvEndStream())
        check(state.ensureRecvOpen().unwrap() == false)
        check(state.ensureReason(PollReset.Streaming).unwrap() == Reason.INTERNAL_ERROR)
    }

    @kotlin.test.Test
    public fun recvEofPreservesReceivedEndStream() {
        val state = halfClosedRemote()
        state.recvEof()
        check(state.isRecvEndStream())
        check(state.ensureRecvOpen().unwrap() == false)
        check(state.ensureReason(PollReset.Streaming).isErr())
    }
}
