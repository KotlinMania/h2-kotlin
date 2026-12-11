// port-lint: source proto/connection.rs
package io.github.kotlinmania.h2.proto.connection

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futurescore.Stream
import io.github.kotlinmania.h2.codec.Codec
import io.github.kotlinmania.h2.codec.buffer
import io.github.kotlinmania.h2.codec.error.UserError
import io.github.kotlinmania.h2.codec.pollReady
import io.github.kotlinmania.h2.codec.shutdown
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.data.Data
import io.github.kotlinmania.h2.frame.goaway.GoAway
import io.github.kotlinmania.h2.frame.headers.Headers
import io.github.kotlinmania.h2.frame.headers.PushPromise
import io.github.kotlinmania.h2.frame.priority.Priority
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.frame.reset.Reset
import io.github.kotlinmania.h2.frame.settings.DEFAULT_INITIAL_WINDOW_SIZE
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.h2.frame.windowupdate.WindowUpdate
import io.github.kotlinmania.h2.proto.DEFAULT_DATA_FRAME_BUDGET
import io.github.kotlinmania.h2.proto.DEFAULT_RESET_STREAM_MAX
import io.github.kotlinmania.h2.proto.MIN_DEFAULT_RESET_STREAM_MAX
import io.github.kotlinmania.h2.proto.RESET_STREAM_LIMIT_MULTIPLIER
import io.github.kotlinmania.h2.proto.WindowSize
import io.github.kotlinmania.h2.proto.error.Error
import io.github.kotlinmania.h2.proto.error.Initiator
import io.github.kotlinmania.h2.proto.peer.Dyn
import io.github.kotlinmania.h2.proto.peer.Peer
import io.github.kotlinmania.h2.proto.pingpong.PingPong
import io.github.kotlinmania.h2.proto.pingpong.UserPings
import io.github.kotlinmania.h2.proto.streams.prioritize.Prioritized
import io.github.kotlinmania.h2.proto.streams.streams.DynStreams
import io.github.kotlinmania.h2.proto.streams.streams.RecvOutcome
import io.github.kotlinmania.h2.proto.streams.streams.StreamRef
import io.github.kotlinmania.h2.proto.streams.streams.Streams
import io.github.kotlinmania.h2.share.Ping
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.num.saturatingMul
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tracing.Span
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.debugSpan
import io.github.kotlinmania.tracing.trace
import io.github.kotlinmania.tracing.traceSpan

/**
 * An H2 connection
 */
public open class Connection<T, P, B : Buf, Poll> internal constructor(
    codecCtorArg: Codec<T, Prioritized<B>>,
    innerCtorArg: ConnectionInner<P, B, Poll>,
) where P : Peer<Poll> {
    /**
     * Read / write frame values
     */
    public var codec: Codec<T, Prioritized<B>> = codecCtorArg
        internal set

    public var inner: ConnectionInner<P, B, Poll> = innerCtorArg
        internal set

    override fun toString(): String = "Connection(codec=$codec, inner=$inner)"

    public open fun drop(dynPFn: () -> Dyn) {
        // Ignore errors as this indicates that the mutex is poisoned.
        this.inner.streams.recvEof(true, dynPFn)
    }

    public companion object {
        public operator fun <T, P, B : Buf, Poll> invoke(
            codec: Codec<T, Prioritized<B>>,
            inner: ConnectionInner<P, B, Poll>,
        ): Connection<T, P, B, Poll> where P : Peer<Poll> = Connection<T, P, B, Poll>(
            codecCtorArg = codec,
            innerCtorArg = inner,
        )

        public fun <Poll, T, P, B> new(codec: Codec<T, Prioritized<B>>, config: Config, namePVal: String = "", dynPFn: () -> Dyn): Connection<T, P, B, Poll> where B : Buf, P : Peer<Poll>, T : AsyncRead, T : AsyncWrite {
            fun streamsConfig(config1: Config): Config {
                val remoteMaxInitiated = config1.settings.maxConcurrentStreams()?.let({ max -> max.toInt() })
                return Config(initialMaxSendStreams = config1.initialMaxSendStreams, localMaxBufferSize = config1.maxSendBufferSize, localNextStreamId = config1.nextStreamId, localPushEnabled = (config1.settings.isPushEnabled() ?: true), extendedConnectProtocolEnabled = (config1.settings.isExtendedConnectProtocolEnabled() ?: false), localResetDuration = config1.resetStreamDuration, localResetMax = (config1.resetStreamMax ?: {
                    (remoteMaxInitiated?.let({ max ->
                        maxOf(max.saturatingMul(RESET_STREAM_LIMIT_MULTIPLIER), MIN_DEFAULT_RESET_STREAM_MAX)
                    }) ?: DEFAULT_RESET_STREAM_MAX)
                }()), remoteResetMax = config1.remoteResetStreamMax, remoteInitWindowSz = DEFAULT_INITIAL_WINDOW_SIZE, remoteMaxInitiated = remoteMaxInitiated, localMaxErrorResetStreams = config1.localErrorResetStreamsMax, dataFrameBudget = config1.dataFrameBudget)
            }
            val streams = Streams.new<B, P>(streamsConfig(config), dynPFn)
            val span = debugSpan(parent, None, "Connection", peer, P, NAME)
            span.followsFrom(Span.current())
            return Connection(codec = codec, inner = ConnectionInner(state = State.Open, error = null, goAway = GoAway.new(), pendingRefusal = null, pingPong = PingPong.new(), settings = Settings.new(config.settings), streams = streams, span = span, phantom = PhantomData()))
        }
    }
}

// Extracted part of `Connection` which does not depend on `T`. Reduces the amount of duplicated
// method instantiations.
public open class ConnectionInner<P, B : Buf, Poll> internal constructor(
    /**
     * Tracks the connection level state transitions.
     */
    public var state: State,
    /**
     * An error to report back once complete.
     *
     * This exists separately from State in order to support
     * graceful shutdown.
     */
    public var error: GoAway?,
    /**
     * Pending GOAWAY frames to write.
     */
    public var goAway: io.github.kotlinmania.h2.proto.error.GoAway,
    /**
     * A refused stream to reset before receiving another frame.
     */
    public var pendingRefusal: StreamId?,
    /**
     * Ping/pong handler
     */
    public var pingPong: PingPong,
    /**
     * Connection settings
     */
    public var settings: Settings,
    streamsCtorArg: Streams<B, P, Poll>,
    /**
     * A `tracing` span tracking the scope of the connection.
     */
    public var span: Span,
    phantomCtorArg: PhantomData<P>,
) where P : Peer<Poll> {
    /**
     * Stream state handler
     */
    public var streams: Streams<B, P, Poll> = streamsCtorArg
        internal set

    /**
     * Client or server
     */
    public var phantom: PhantomData<P> = phantomCtorArg
        internal set

    override fun toString(): String = "ConnectionInner(state=$state, error=$error, goAway=$goAway, pendingRefusal=$pendingRefusal, pingPong=$pingPong, settings=$settings, streams=$streams, span=$span, phantom=$phantom)"

    public open fun asDyn(): DynConnection<B> {
        val state = this.state
        val goAway = this.goAway
        val streams = this.streams
        val error = this.error
        val pingPong = this.pingPong
        val streams1 = streams.asDyn()
        return DynConnection(state = state, goAway = goAway, streams = streams1, error = error, pingPong = pingPong)
    }

    public companion object {
        public operator fun <P, B : Buf, Poll> invoke(
            state: State,
            error: GoAway?,
            goAway: io.github.kotlinmania.h2.proto.error.GoAway,
            pendingRefusal: StreamId?,
            pingPong: PingPong,
            settings: Settings,
            streams: Streams<B, P, Poll>,
            span: Span,
            phantom: PhantomData<P>,
        ): ConnectionInner<P, B, Poll> where P : Peer<Poll> = ConnectionInner<P, B, Poll>(
            state = state,
            error = error,
            goAway = goAway,
            pendingRefusal = pendingRefusal,
            pingPong = pingPong,
            settings = settings,
            streamsCtorArg = streams,
            span = span,
            phantomCtorArg = phantom,
        )
    }
}

public open class DynConnection<B : Buf> internal constructor(
    public var state: State,
    internal var goAway: io.github.kotlinmania.h2.proto.error.GoAway,
    streamsCtorArg: DynStreams<B>,
    public var error: GoAway?,
    public var pingPong: PingPong,
) {
    public var streams: DynStreams<B> = streamsCtorArg
        internal set

    public open fun goAway(id: StreamId, e: Reason) {
        val frame = Frame.GoAway.new(id, e)
        this.streams.sendGoAway(id)
        this.goAway.goAway(frame)
    }

    public open fun goAwayNow(e: Reason) {
        val lastProcessedId = this.streams.lastProcessedId()
        val frame = Frame.GoAway.new(lastProcessedId, e)
        this.goAway.goAwayNow(frame)
    }

    public open fun goAwayNowData(e: Reason, data: Bytes) {
        val lastProcessedId = this.streams.lastProcessedId()
        val frame = Frame.GoAway.withDebugData(lastProcessedId, e, data)
        this.goAway.goAwayNow(frame)
    }

    public open fun goAwayFromUser(e: Reason) {
        val lastProcessedId = this.streams.lastProcessedId()
        val frame = Frame.GoAway.new(lastProcessedId, e)
        this.goAway.goAwayFromUser(frame)
        // Notify all streams of reason we're abruptly closing.
        this.streams.handleError(Error.userGoAway(e))
    }

    public open fun handlePoll2Result(result: Result<Unit, Error>): Result<Unit, Error> {
        return when {
            // The connection has shutdown normally
            result is Result.Ok -> {
                this.state = State.Closing(Reason.NO_ERROR, Initiator.Library)
                Result.Ok<Unit, Error>(Unit)
            }
            // Attempting to read a frame resulted in a connection level
            // error. This is handled by setting a GOAWAY frame followed by
            // terminating the connection.
            result is Result.Err && result.errValue() is Error.GoAway -> {
                val errValueVal = result.errValue()
                val (debugData, reason, initiator) = errValueVal as Error.GoAway
                this.handleGoAway(reason, debugData, initiator)
                Result.Ok<Unit, Error>(Unit)
            }
            // Attempting to read a frame resulted in a stream level error.
            // Locally detected stream errors are reported to the peer with
            // RST_STREAM. Remotely initiated resets have already been applied
            // by the streams state machine and must not be echoed back.
            result is Result.Err && result.errValue() is Error.Reset -> {
                val errValueVal1 = result.errValue()
                val (id, reason1, initiator1) = errValueVal1 as Error.Reset
                if (initiator1 == Initiator.Remote) {
                    trace(id, reason1, initiator1, "stream reset")
                    return Result.Ok<Unit, Error>(Unit)
                }
                check(initiator1 == Initiator.Library)
                trace(id, reason1, initiator1, "stream error")
                run {
                    val matchVal = this.streams.sendReset(id, reason1)
                    when {
                        matchVal is Result.Ok -> Unit
                        matchVal is Result.Err && matchVal.errValue() is io.github.kotlinmania.h2.proto.error.GoAway -> {
                            val errValueVal2 = matchVal.errValue()
                            val debugData1 = (errValueVal2 as io.github.kotlinmania.h2.proto.error.GoAway).debugData
                            val reason2 = (errValueVal2 as io.github.kotlinmania.h2.proto.error.GoAway).reason
                            this.handleGoAway(reason2, debugData1, Initiator.Library)
                        }
                        else -> error("unreachable")
                    }
                }
                Result.Ok<Unit, Error>(Unit)
            }
            // Attempting to read a frame resulted in an I/O error. All
            // active streams must be reset.
            //
            // Note: Are I/O errors recoverable?
            result is Result.Err && result.errValue() is Error.Io -> {
                val errValueVal3 = result.errValue()
                val (kind, inner) = errValueVal3 as Error.Io
                debug(error, kind, "Connection::poll; IO error")
                val e = Error.Io(kind, inner)
                // Reset all active streams
                this.streams.handleError(e.clone())
                // Some client implementations drop the connections without notifying its peer
                // Attempting to read after the client dropped the connection results in UnexpectedEof
                // If as a server, we don't have anything more to send, just close the connection
                // without error
                //
                // See https://github.com/hyperium/hyper/issues/3427
                if (
                    this.streams.isBufferEmpty() &&
                        when (kind) {
                            ErrorKind.UnexpectedEof -> true
                            else -> false
                        } && (this.streams.isServer() || this.error?.let({ f -> f.reason() == Reason.NO_ERROR }) == true)
                ) {
                    this.state = State.Closed(Reason.NO_ERROR, Initiator.Library)
                    return Result.Ok<Unit, Error>(Unit)
                }
                // Return the error
                Result.Err<Unit, Error>(e)
            }
            else -> error("unreachable")
        }
    }

    public open fun handleGoAway(reason: Reason, debugData: Bytes, initiator: Initiator) {
        val e = Error.GoAway(debugData.clone(), reason, initiator)
        debug(error, e, "Connection::poll; connection error")
        // We may have already sent a GOAWAY for this error,
        // if so, don't send another, just flush and close up.
        if ((this.goAway.goingAway()?.let({ frame -> frame.reason() == reason }) ?: false)) {
            trace("    -> already going away")
            this.state = State.Closing(reason, initiator)
            return
        }
        // Reset all active streams
        this.streams.handleError(e)
        this.goAwayNowData(reason, debugData)
    }

    public open fun recvFrame(frame: Frame<Bytes>?): Result<ReceivedFrame, Error> {
        when (frame) {
            is Frame.Headers -> {
                val (frame1) = frame
                trace(frame1, "recv HEADERS")
                when (val matchVal = when (val tryResult = this.streams.recvHeaders(frame1)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<ReceivedFrame, Error>(tryResult.errValue()) }) {
                    Streams.RecvOutcome.Processed -> Unit
                    is RecvOutcome.Refused -> {
                        val (id) = matchVal
                        return Result.Ok<ReceivedFrame, Error>(ReceivedFrame.Refused(id))
                    }
                }
            }
            is Data<Bytes> -> {
                val (frame2) = frame as Data<Bytes>
                trace(frame2, "recv DATA")
                when (val tryResult = this.streams.recvData(frame2)) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err<ReceivedFrame, Error>(tryResult.errValue())
                }
            }
            is Frame.Reset -> {
                val (frame3) = frame
                trace(frame3, "recv RST_STREAM")
                when (val tryResult = this.streams.recvReset(frame3)) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err<ReceivedFrame, Error>(tryResult.errValue())
                }
            }
            is io.github.kotlinmania.h2.client.PushPromise -> {
                val (frame4) = frame
                trace(frame4, "recv PUSH_PROMISE")
                when (val matchVal1 = when (val tryResult = this.streams.recvPushPromise(frame4)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<ReceivedFrame, Error>(tryResult.errValue()) }) {
                    Streams.RecvOutcome.Processed -> Unit
                    is RecvOutcome.Refused -> {
                        val (id1) = matchVal1
                        return Result.Ok<ReceivedFrame, Error>(ReceivedFrame.Refused(id1))
                    }
                }
            }
            is Frame.Settings -> {
                val (frame5) = frame
                trace(frame5, "recv SETTINGS")
                return Result.Ok<ReceivedFrame, Error>(ReceivedFrame.Settings(frame5))
            }
            is io.github.kotlinmania.h2.proto.error.GoAway -> {
                val (frame6) = frame
                trace(frame6, "recv GOAWAY")
                // This should prevent starting new streams,
                // but should allow continuing to process current streams
                // until they are all EOS. Once they are, State should
                // transition to GoAway.
                when (val tryResult = this.streams.recvGoAway(frame6)) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err<ReceivedFrame, Error>(tryResult.errValue())
                }
                this.error = frame6
            }
            is Frame.Ping -> {
                val (frame7) = frame
                trace(frame7, "recv PING")
                val status = this.pingPong.recvPing(frame7)
                if (status.isShutdown()) {
                    check(this.goAway.isGoingAway()) { "received unexpected shutdown ping" }
                    val lastProcessedId = this.streams.lastProcessedId()
                    this.goAway(lastProcessedId, Reason.NO_ERROR)
                }
            }
            is Frame.WindowUpdate -> {
                val (frame8) = frame
                trace(frame8, "recv WINDOW_UPDATE")
                when (val tryResult = this.streams.recvWindowUpdate(frame8)) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err<ReceivedFrame, Error>(tryResult.errValue())
                }
            }
            is Frame.Priority -> {
                val (frame9) = frame
                trace(frame9, "recv PRIORITY")
            }
            null -> {
                trace("codec closed")
                this.streams.recvEof(false).expect("mutex poisoned")
                return Result.Ok<ReceivedFrame, Error>(ReceivedFrame.Done)
            }
        }
        return Result.Ok<ReceivedFrame, Error>(ReceivedFrame.Continue)
    }

    public companion object {
        public operator fun <B : Buf> invoke(
            state: State,
            goAway: io.github.kotlinmania.h2.proto.error.GoAway,
            streams: DynStreams<B>,
            error: GoAway?,
            pingPong: PingPong,
        ): DynConnection<B> = DynConnection<B>(
            state = state,
            goAway = goAway,
            streamsCtorArg = streams,
            error = error,
            pingPong = pingPong,
        )
    }
}

public open class Config(
    public var nextStreamId: StreamId,
    public var initialMaxSendStreams: Int,
    public var maxSendBufferSize: Int,
    public var resetStreamDuration: Duration,
    public var resetStreamMax: Int?,
    public var remoteResetStreamMax: Int,
    public var localErrorResetStreamsMax: Int?,
    public var settings: Settings,
    public var dataFrameBudget: DataFrameBudget,
) {
    public open fun clone(): Config = Config(nextStreamId, initialMaxSendStreams, maxSendBufferSize, resetStreamDuration, resetStreamMax, remoteResetStreamMax, localErrorResetStreamsMax, settings, dataFrameBudget)

    override fun toString(): String = "Config(nextStreamId=$nextStreamId, initialMaxSendStreams=$initialMaxSendStreams, maxSendBufferSize=$maxSendBufferSize, resetStreamDuration=$resetStreamDuration, resetStreamMax=$resetStreamMax, remoteResetStreamMax=$remoteResetStreamMax, localErrorResetStreamsMax=$localErrorResetStreamsMax, settings=$settings, dataFrameBudget=$dataFrameBudget)"

    public companion object
}

public sealed class DataFrameBudget {
    public data object Auto : DataFrameBudget()
    public data class Configured(
        public var value: Int,
    ) : DataFrameBudget()

    public open fun resolve(connectionWindow: WindowSize?): Int =
        when (this) {
            is DataFrameBudget.Configured -> {
                val (budget) = this
                budget
            }
            DataFrameBudget.Auto -> {
                val window = (connectionWindow ?: DEFAULT_INITIAL_WINDOW_SIZE)
                val budget1 = window.toInt() / 2
                maxOf(budget1, DEFAULT_DATA_FRAME_BUDGET)
            }
        }

    public open fun isAuto(): Boolean =
        when (this) {
            DataFrameBudget.Auto -> true
            else -> false
        }
}

public sealed class State {
    /**
     * Currently open in a sane state
     */
    public data object Open : State()

    /**
     * The codec must be flushed
     */
    public data class Closing(
        public var field0: Reason,
        public var field1: Initiator,
    ) : State()

    /**
     * In a closed state
     */
    public data class Closed(
        public var field0: Reason,
        public var field1: Initiator,
    ) : State()
}

/**
 * connection flow control
 */
public fun <Poll, T, P, B> Connection<T, P, B, Poll>.setTargetWindowSize(size: WindowSize) where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf {
    val res = this.inner.streams.setTargetConnectionWindowSize(size)
    // Note: proper error handling
    check(res.isOk())
}

/**
 * Send a new SETTINGS frame with an updated initial window size.
 */
public fun <Poll, T, P, B> Connection<T, P, B, Poll>.setInitialWindowSize(size: WindowSize): Result<Unit, UserError> where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf {
    val settings = Frame.Settings.default()
    settings.setInitialWindowSize(size)
    return this.inner.settings.sendSettings(settings)
}

/**
 * Send a new SETTINGS frame with extended CONNECT protocol enabled.
 */
public fun <Poll, T, P, B> Connection<T, P, B, Poll>.setEnableConnectProtocol(): Result<Unit, UserError> where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf {
    val settings = Frame.Settings.default()
    settings.setEnableConnectProtocol(1)
    return this.inner.settings.sendSettings(settings)
}

/**
 * Returns the maximum number of concurrent streams that may be initiated
 * by this peer.
 */
public fun <Poll, T, P, B> Connection<T, P, B, Poll>.maxSendStreams(): Int where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf = this.inner.streams.maxSendStreams()

/**
 * Returns the maximum number of concurrent streams that may be initiated
 * by the remote peer.
 */
public fun <Poll, T, P, B> Connection<T, P, B, Poll>.maxRecvStreams(): Int where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf = this.inner.streams.maxRecvStreams()

/**
 * Returns `Ready` when the connection is ready to receive a frame.
 *
 * Returns `Error` as this may raise errors that are caused by delayed
 * processing of received frames.
 */
public fun <Poll, T, P, B> Connection<T, P, B, Poll>.pollReady(cx: Context): Poll<Result<Unit, Error>> where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf {
    this.inner.span.enter()
    val span = traceSpan("poll_ready")
    span.enter()
    when (val tryResult = when (val matchVal = this.inner.pingPong.sendPendingPong(cx, this.codec)) {
        is Poll.Ready -> {
            val (r) = matchVal
            r
        }
        Poll.Pending -> {
            return Poll.Pending
        }
    }) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
    }
    when (val tryResult = when (val matchVal1 = this.inner.pingPong.sendPendingPing(cx, this.codec)) {
        is Poll.Ready -> {
            val (r1) = matchVal1
            r1
        }
        Poll.Pending -> {
            return Poll.Pending
        }
    }) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
    }
    when (val tryResult = when (val matchVal2 = this.inner.settings.pollSend(cx, this.codec, this.inner.streams)) {
        is Poll.Ready -> {
            val (r2) = matchVal2
            r2
        }
        Poll.Pending -> {
            return Poll.Pending
        }
    }) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
    }
    when (val matchVal3 = this.inner.pendingRefusal) {
        null -> {}
        else -> {
            val id = matchVal3
            when (val tryResult = when (val matchVal4 = this.codec.pollReady(cx)) {
                is Poll.Ready -> {
                    val (r3) = matchVal4
                    r3
                }
                Poll.Pending -> {
                    return Poll.Pending
                }
            }) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            }
            when (val tryResult = this.inner.streams.countPendingRefusal()) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
            }
            this.codec.buffer(Frame.from(Frame.Reset.new(id, Reason.REFUSED_STREAM))).expect("invalid RST_STREAM frame")
            this.inner.pendingRefusal = null
        }
    }
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

/**
 * Send any pending GOAWAY frames.
 *
 * This will return `Some(reason)` if the connection should be closed
 * afterwards. If this is a graceful shutdown, this returns `None`.
 */
public fun <Poll, T, P, B> Connection<T, P, B, Poll>.pollGoAway(cx: Context): Poll<Result<Reason, io.github.kotlinmania.rustlang.core.io.error.Error>?> where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf = this.inner.goAway.sendPendingGoAway(cx, this.codec)

public fun <Poll, T, P, B> Connection<T, P, B, Poll>.goAwayFromUser(e: Reason) where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf {
    this.inner.asDyn().goAwayFromUser(e)
}

public fun <Poll, T, P, B> Connection<T, P, B, Poll>.takeError(ours: Reason, initiator: Initiator): Result<Unit, Error> where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf {
    val (debugData, theirs) =
        run { val optRecv0 = this.inner.error.also { this.inner.error = null }; val optDefault0 = Pair(Bytes.new(), Reason.NO_ERROR); if (optRecv0 != null) optRecv0.let({ frame ->
            Pair(frame.debugData().clone(), frame.reason())
        }) else optDefault0 }
    return run {
        val matchVal = Pair(ours, theirs)
        when {
            matchVal.first == Reason.NO_ERROR && matchVal.second == Reason.NO_ERROR -> Result.Ok<Unit, Error>(Unit)
            matchVal.second == Reason.NO_ERROR -> {
                val ours1 = matchVal.first
                Result.Err<Unit, Error>(Error.GoAway(Bytes.new(), ours1, initiator))
            }
            // If both sides reported an error, give their
            // error back to th user. We assume our error
            // was a consequence of their error, and less
            // important.
            else -> {
                val theirs1 = matchVal.second
                Result.Err<Unit, Error>(Error.remoteGoAway(debugData, theirs1))
            }
        }
    }
}

public fun <Poll, T, P, B> Connection<T, P, B, Poll>.remoteGoAwayIfIdle(): Error? where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf {
    val frame = (this.inner.error ?: return null)
    if (frame.reason() == Reason.NO_ERROR || this.inner.streams.hasStreams()) {
        return null
    }
    // A later transport error should not hide the peer's shutdown reason
    // once all streams have finished or been rejected by its GOAWAY.
    return Error.remoteGoAway(frame.debugData().clone(), frame.reason())
}

/**
 * Closes the connection by transitioning to a GOAWAY state
 * iff there are no streams or references
 */
public fun <Poll, T, P, B> Connection<T, P, B, Poll>.maybeCloseConnectionIfNoStreams() where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf {
    // If we poll() and realize that there are no streams or references
    // then we can close the connection by transitioning to GOAWAY
    if (!this.inner.streams.hasStreamsOrOtherReferences()) {
        this.inner.asDyn().goAwayNow(Reason.NO_ERROR)
    }
}

/**
 * Checks if there are any streams
 */
public fun <Poll, T, P, B> Connection<T, P, B, Poll>.hasStreams(): Boolean where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf = this.inner.streams.hasStreams()

/**
 * Checks if there are any streams or references left
 */
public fun <Poll, T, P, B> Connection<T, P, B, Poll>.hasStreamsOrOtherReferences(): Boolean where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf {
    // If we poll() and realize that there are no streams or references
    // then we can close the connection by transitioning to GOAWAY
    return this.inner.streams.hasStreamsOrOtherReferences()
}

public fun <Poll, T, P, B> Connection<T, P, B, Poll>.takeUserPings(): UserPings? where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf = this.inner.pingPong.takeUserPings()

/**
 * Advances the internal state of the connection.
 */
public fun <Poll, T, P, B> Connection<T, P, B, Poll>.poll(cx: Context): Poll<Result<Unit, Error>> where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf {
    // Note(eliza): cloning the span is unfortunately necessary here in
    // order to placate the borrow checker — `self` is mutably borrowed by
    // `poll2`, which means that we can't borrow `self.span` to enter it.
    // The clone is just an atomic ref bump.
    val span = this.inner.span.clone()
    span.enter()
    val span1 = traceSpan("poll")
    span1.enter()
    while (true) {
        trace(connection, state, this, inner, state)
        // Note: probably clean up this glob of code
        when (val matchVal = this.inner.state) {
            // When open, continue to poll a frame
            State.Open -> {
                val result1 =
                    when (val matchVal1 = this.poll2(cx)) {
                        is Ready -> {
                            val (result) = matchVal1
                            result
                        }
                        // The connection is not ready to make progress
                        Poll.Pending -> {
                            when (val tryResult = when (val matchVal2 = this.inner.streams.pollComplete(cx, this.codec)) {
                                is Poll.Ready -> {
                                    val (r) = matchVal2
                                    r
                                }
                                Poll.Pending -> {
                                    return Poll.Pending
                                }
                            }.mapErr({ err -> (this.remoteGoAwayIfIdle() ?: err.into()) })) {
                                is Result.Ok<*, *> -> tryResult.okValue()
                                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                            }
                            if ((this.inner.error != null || this.inner.goAway.shouldCloseOnIdle()) && !this.inner.streams.hasStreams()) {
                                this.inner.asDyn().goAwayNow(Reason.NO_ERROR)
                                continue
                            }
                            return Poll.Pending
                        }
                    }
                if (
                    when {
                        result1 is Result.Err && result1.errValue() is Error.Io -> true
                        else -> false
                    }
                ) {
                    when (val matchVal3 = this.remoteGoAwayIfIdle()) {
                        null -> {}
                        else -> {
                            val err = matchVal3
                            return Poll.Ready(Result.Err(err))
                        }
                    }
                }
                when (val tryResult = this.inner.asDyn().handlePoll2Result(result1)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
            }
            is State.Closing -> {
                val (reason, initiator) = matchVal
                trace("connection closing after flush")
                when (val tryResult = when (val matchVal4 = this.codec.shutdown(cx)) {
                    is Poll.Ready -> {
                        val (r1) = matchVal4
                        r1
                    }
                    Poll.Pending -> {
                        return Poll.Pending
                    }
                }.mapErr({ err1 ->
                    (this.remoteGoAwayIfIdle() ?: err1.into())
                })) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
                // Transition the state to error
                this.inner.state = State.Closed(reason, initiator)
            }
            is State.Closed -> {
                val (reason1, initiator1) = matchVal
                return Poll.Ready(this.takeError(reason1, initiator1))
            }
        }
    }
}

public fun <Poll, T, P, B> Connection<T, P, B, Poll>.poll2(cx: Context): Poll<Result<Unit, Error>> where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf {
    // This happens outside of the loop to prevent needing to do a clock
    // check and then comparison of the queue possibly multiple times a
    // second (and thus, the clock wouldn't have changed enough to matter).
    this.clearExpiredResetStreams()
    while (true) {
        // First, ensure that the `Connection` is able to receive a frame
        //
        // The order here matters:
        // - pollGoAway may buffer a graceful shutdown GOAWAY frame
        // - If it has, we've also added a PING to be sent in pollReady
        when (val matchVal1 = when (val matchVal = when (val tryResult = this.pollGoAway(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()); else -> error("Unexpected Result variant: $tryResult") }) {
            is Poll.Ready -> {
                val (r) = matchVal
                r
            }
            Poll.Pending -> {
                return Poll.Pending
            }
        }) {
            null -> {}
            else -> {
                val reason = matchVal1
                if (this.inner.goAway.shouldCloseNow()) {
                    if (this.inner.goAway.isUserInitiated()) {
                        // A user initiated abrupt shutdown shouldn't return
                        // the same error back to the user.
                        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                    } else {
                        return Poll.Ready(Result.Err(Error.libraryGoAway(reason)))
                    }
                }
                // Only NO_ERROR should be waiting for idle
                check(reason == Reason.NO_ERROR)
            }
        }
        when (val tryResult = when (val matchVal2 = this.pollReady(cx)) {
            is Poll.Ready -> {
                val (r1) = matchVal2
                r1
            }
            Poll.Pending -> {
                return Poll.Pending
            }
        }) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
        }
        when (val matchVal4 = when (val tryResult = this.inner.asDyn().recvFrame(
            when (val matchVal3 = when (val tryResult = Pin.new(this.codec).pollNext(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
                is Poll.Ready -> {
                    val (r2) = matchVal3
                    r2
                }
                Poll.Pending -> {
                    return Poll.Pending
                }
            },
        )) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
            is ReceivedFrame.Settings -> {
                val (frame) = matchVal4
                when (val tryResult = this.inner.settings.recvSettings(frame, this.codec, this.inner.streams)) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
            }
            is ReceivedFrame.Refused -> {
                val (id) = matchVal4
                check(this.inner.pendingRefusal == null)
                this.inner.pendingRefusal = id
            }
            ReceivedFrame.Continue -> Unit
            ReceivedFrame.Done -> {
                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
        }
    }
}

public fun <Poll, T, P, B> Connection<T, P, B, Poll>.clearExpiredResetStreams() where T : AsyncRead, T : AsyncWrite, P : Peer<Poll>, B : Buf {
    this.inner.streams.clearExpiredResetStreams()
}

public sealed class ReceivedFrame {
    public data class Refused(
        public var value: StreamId,
    ) : ReceivedFrame()
    public data class Settings(
        public var value: Settings,
    ) : ReceivedFrame()
    public data object Continue : ReceivedFrame()
    public data object Done : ReceivedFrame()
}

public fun <T, B> Connection<T, io.github.kotlinmania.h2.client.Peer, B, Poll>.streams(): Streams<B, io.github.kotlinmania.h2.client.Peer, Poll> where T : AsyncRead, T : AsyncWrite, B : Buf = this.inner.streams

public fun <T, B> Connection<T, io.github.kotlinmania.h2.server.Peer, B, Poll>.nextIncoming(): StreamRef<B>? where T : AsyncRead, T : AsyncWrite, B : Buf = this.inner.streams.nextIncoming()

// Graceful shutdown only makes sense for server peers.
public fun <T, B> Connection<T, io.github.kotlinmania.h2.server.Peer, B, Poll>.goAwayGracefully() where T : AsyncRead, T : AsyncWrite, B : Buf {
    if (this.inner.goAway.isGoingAway()) {
        // No reason to start a new one.
        return
    }
    // According to http://httpwg.org/specs/rfc7540.html#GOAWAY:
    //
    // > A server that is attempting to gracefully shut down a connection
    // > SHOULD send an initial GOAWAY frame with the last stream
    // > identifier set to 2^31-1 and a NO_ERROR code. This signals to the
    // > client that a shutdown is imminent and that initiating further
    // > requests is prohibited. After allowing time for any in-flight
    // > stream creation (at least one round-trip time), the server can
    // > send another GOAWAY frame with an updated last stream identifier.
    // > This ensures that a connection can be cleanly shut down without
    // > losing requests.
    this.inner.asDyn().goAway(StreamId.MAX, Reason.NO_ERROR)
    // We take the advice of waiting 1 RTT literally, and wait
    // for a pong before proceeding.
    this.inner.pingPong.pingShutdown()
}
