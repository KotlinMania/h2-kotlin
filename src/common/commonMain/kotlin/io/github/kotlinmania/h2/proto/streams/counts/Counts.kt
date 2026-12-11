// port-lint: source proto/streams/counts.rs
package io.github.kotlinmania.h2.proto.streams.counts

import io.github.kotlinmania.h2.frame.settings.Settings
import io.github.kotlinmania.h2.proto.DEFAULT_DATA_FRAME_OVERHEAD_THRESHOLD
import io.github.kotlinmania.h2.proto.MAX_RECV_EMPTY_DATA_FRAMES
import io.github.kotlinmania.h2.proto.WindowSize
import io.github.kotlinmania.h2.proto.connection.DataFrameBudget
import io.github.kotlinmania.h2.proto.peer.Dyn
import io.github.kotlinmania.h2.proto.streams.Config
import io.github.kotlinmania.h2.proto.streams.store.Ptr
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.num.saturatingSub
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.std.thread.functions.panicking
import io.github.kotlinmania.tracing.trace

public open class Budget(
    public var spent: Int,
    @set:kotlin.jvm.JvmName("assignMaxField") public var max: Int,
) {
    override fun toString(): String = "Budget(spent=$spent, max=$max)"

    public open fun consume(amount: Int): Result<Unit, BudgetExhausted> {
        val spent = when (val tryResult = (this.spent.checkedAdd(amount)?.let { Result.Ok<Int, BudgetExhausted>(it) } ?: Result.Err<Int, BudgetExhausted>(BudgetExhausted()))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, BudgetExhausted>(tryResult.errValue()) }
        if (spent > this.max) {
            return Result.Err<Unit, BudgetExhausted>(BudgetExhausted())
        }
        this.spent = spent
        return Result.Ok<Unit, BudgetExhausted>(Unit)
    }

    public open fun replenish(amount: Int) {
        this.spent = this.spent.saturatingSub(amount)
    }

    public open fun setMax(max: Int) {
        this.max = max
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<Budget> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "Budget",
                    fields = listOf(
                        FieldSpec("spent", 4L, 4L),
                        FieldSpec("max", 4L, 4L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    Budget(
                        (PrimitiveLayouts.USIZE32).readNative(addr),
                        (PrimitiveLayouts.USIZE32).readNative(addr + 4L),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.USIZE32).writeNative(addr, value.spent)
                    (PrimitiveLayouts.USIZE32).writeNative(addr + 4L, value.max)
                },
            )

        public fun typeLayout(): StructTypeLayout<Budget> = TYPE_LAYOUT

        public fun new(max: Int): Budget = Budget(spent = 0, max = max)
    }
}

public open class BudgetExhausted {
    override fun toString(): String = "BudgetExhausted()"

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<BudgetExhausted> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "BudgetExhausted",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    BudgetExhausted()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<BudgetExhausted> = TYPE_LAYOUT
    }
}

public open class Counts(
    /**
     * Acting as a client or server. This allows us to track which values to
     * inc / dec.
     */
    internal var peer: Dyn,
    /**
     * Maximum number of locally initiated streams
     */
    internal var maxSendStreams: Int,
    /**
     * Current number of remote initiated streams
     */
    public var numSendStreams: Int,
    /**
     * Maximum number of remote initiated streams
     */
    internal var maxRecvStreams: Int,
    /**
     * Current number of locally initiated streams
     */
    public var numRecvStreams: Int,
    /**
     * Maximum number of pending locally reset streams
     */
    public var maxLocalResetStreams: Int,
    /**
     * Current number of pending locally reset streams
     */
    public var numLocalResetStreams: Int,
    /**
     * Max number of "pending accept" streams that were remotely reset
     */
    internal var maxRemoteResetStreams: Int,
    /**
     * Current number of "pending accept" streams that were remotely reset
     */
    public var numRemoteResetStreams: Int,
    /**
     * Maximum number of locally reset streams due to protocol error across
     * the scope of the connection.
     *
     * When this gets exceeded, we issue GOAWAYs.
     */
    public var maxLocalErrorResetStreams: Int?,
    /**
     * Total number of locally reset streams due to protocol error across the
     * scope of the connection.
     */
    public var numLocalErrorResetStreams: Int,
    /**
     * connection-level budget for DATA framing overhead.
     */
    public var dataFrameBudget: Budget,
    /**
     * Whether the DATA frame budget follows the target connection window.
     */
    public var dataFrameBudgetIsAuto: Boolean,
    /**
     * Number of empty, non-final DATA frames received over the scope of
     * the connection.
     */
    public var numRecvEmptyDataFrames: Int,
) : AutoCloseable {
    override fun toString(): String = "Counts(peer=$peer, maxSendStreams=$maxSendStreams, numSendStreams=$numSendStreams, maxRecvStreams=$maxRecvStreams, numRecvStreams=$numRecvStreams, maxLocalResetStreams=$maxLocalResetStreams, numLocalResetStreams=$numLocalResetStreams, maxRemoteResetStreams=$maxRemoteResetStreams, numRemoteResetStreams=$numRemoteResetStreams, maxLocalErrorResetStreams=$maxLocalErrorResetStreams, numLocalErrorResetStreams=$numLocalErrorResetStreams, dataFrameBudget=$dataFrameBudget, dataFrameBudgetIsAuto=$dataFrameBudgetIsAuto, numRecvEmptyDataFrames=$numRecvEmptyDataFrames)"

    override fun close() {
        this.drop()
    }

    public open fun setTargetConnectionWindowSize(size: WindowSize) {
        if (this.dataFrameBudgetIsAuto) {
            this.dataFrameBudget.setMax(DataFrameBudget.Auto.resolve(size))
        }
    }

    /**
     * Records the framing overhead of a DATA frame.
     */
    public open fun recordDataFrame(payloadLen: Int): Result<Unit, BudgetExhausted> {
        return if (payloadLen == 0) {
            this.numRecvEmptyDataFrames = when (val tryResult = (this.numRecvEmptyDataFrames.checkedAdd(1)?.let { Result.Ok<Int, BudgetExhausted>(it) } ?: Result.Err<Int, BudgetExhausted>(BudgetExhausted()))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, BudgetExhausted>(tryResult.errValue()) }
            if (this.numRecvEmptyDataFrames > MAX_RECV_EMPTY_DATA_FRAMES) {
                return Result.Err<Unit, BudgetExhausted>(BudgetExhausted())
            }
            Result.Ok<Unit, BudgetExhausted>(Unit)
        } else if (payloadLen < DEFAULT_DATA_FRAME_OVERHEAD_THRESHOLD) {
            this.dataFrameBudget.consume(DEFAULT_DATA_FRAME_OVERHEAD_THRESHOLD - payloadLen)
        } else {
            this.dataFrameBudget.replenish(payloadLen - DEFAULT_DATA_FRAME_OVERHEAD_THRESHOLD)
            Result.Ok<Unit, BudgetExhausted>(Unit)
        }
    }

    /**
     * Releases the framing overhead of a DATA frame that is no longer
     * buffered internally.
     */
    public open fun releaseDataFrame(payloadLen: Int) {
        if (payloadLen != 0 && payloadLen < DEFAULT_DATA_FRAME_OVERHEAD_THRESHOLD) {
            this.dataFrameBudget.replenish(DEFAULT_DATA_FRAME_OVERHEAD_THRESHOLD - payloadLen)
        }
    }

    /**
     * Returns true when the next opened stream will reach capacity of outbound streams
     *
     * The number of client send streams is incremented in prioritize; sendRequest has to guess if
     * it should wait before allowing another request to be sent.
     */
    public open fun nextSendStreamWillReachCapacity(): Boolean = this.maxSendStreams <= (this.numSendStreams + 1)

    /**
     * Returns the current peer
     */
    public open fun peer(): Dyn = this.peer

    public open fun hasStreams(): Boolean = this.numSendStreams != 0 || this.numRecvStreams != 0

    /**
     * Returns true if we can issue another local reset due to protocol error.
     */
    public open fun canIncNumLocalErrorResets(): Boolean =
        when (val matchVal = this.maxLocalErrorResetStreams) {
            null -> {
                true
            }
            else -> {
                val max = matchVal
                max > this.numLocalErrorResetStreams
            }
        }

    public open fun incNumLocalErrorResets() {
        check(this.canIncNumLocalErrorResets())
        // Increment the number of remote initiated streams
        this.numLocalErrorResetStreams += 1
    }

    public open fun maxLocalErrorResets(): Int? = this.maxLocalErrorResetStreams

    /**
     * Returns true if the receive stream concurrency can be incremented
     */
    public open fun canIncNumRecvStreams(): Boolean = this.maxRecvStreams > this.numRecvStreams

    /**
     * Increments the number of concurrent receive streams.
     *
     * # Panics
     *
     * Panics on failure as this should have been validated before hand.
     */
    public open fun incNumRecvStreams(stream: Ptr) {
        check(this.canIncNumRecvStreams())
        check(!stream.isCounted)
        // Increment the number of remote initiated streams
        this.numRecvStreams += 1
        stream.isCounted = true
    }

    /**
     * Returns true if the send stream concurrency can be incremented
     */
    public open fun canIncNumSendStreams(): Boolean = this.maxSendStreams > this.numSendStreams

    /**
     * Increments the number of concurrent send streams.
     *
     * # Panics
     *
     * Panics on failure as this should have been validated before hand.
     */
    public open fun incNumSendStreams(stream: Ptr) {
        check(this.canIncNumSendStreams())
        check(!stream.isCounted)
        // Increment the number of remote initiated streams
        this.numSendStreams += 1
        stream.isCounted = true
    }

    /**
     * Returns true if the number of pending reset streams can be incremented.
     */
    public open fun canIncNumResetStreams(): Boolean = this.maxLocalResetStreams > this.numLocalResetStreams

    /**
     * Increments the number of pending reset streams.
     *
     * # Panics
     *
     * Panics on failure as this should have been validated before hand.
     */
    public open fun incNumResetStreams() {
        check(this.canIncNumResetStreams())
        this.numLocalResetStreams += 1
    }

    public open fun maxRemoteResetStreams(): Int = this.maxRemoteResetStreams

    /**
     * Returns true if the number of pending REMOTE reset streams can be
     * incremented.
     */
    public open fun canIncNumRemoteResetStreams(): Boolean = this.maxRemoteResetStreams > this.numRemoteResetStreams

    /**
     * Increments the number of pending REMOTE reset streams.
     *
     * # Panics
     *
     * Panics on failure as this should have been validated before hand.
     */
    public open fun incNumRemoteResetStreams() {
        check(this.canIncNumRemoteResetStreams())
        this.numRemoteResetStreams += 1
    }

    public open fun decNumRemoteResetStreams() {
        check(this.numRemoteResetStreams > 0)
        this.numRemoteResetStreams -= 1
    }

    public open fun applyRemoteSettings(settings: Settings, isInitial: Boolean) {
        run {
            val matchVal = settings.maxConcurrentStreams()
            when {
                matchVal != null -> {
                    val value = matchVal
                    this.maxSendStreams = value.toInt()
                }
                isInitial -> this.maxSendStreams = Int.MAX_VALUE
                else -> {}
            }
        }
    }

    /**
     * Run a block of code that could potentially transition a stream's state.
     *
     * If the stream state transitions to closed, this function will perform
     * all necessary cleanup.
     *
     * Note: Is this function still needed?
     */
    public open fun <U> transition(stream: Ptr, f: (Counts, Ptr) -> U): U {
        // Run the action
        val ret = f(this, stream)
        this.transitionAfter(stream)
        return ret
    }

    // Note: move this to macro?
    public open fun transitionAfter(stream: Ptr) {
        trace("transition_after; stream={:?}; state={:?}; is_closed={:?}; pending_send_empty={:?}; buffered_send_data={}; num_recv={}; num_send={}", stream.id, stream.state, stream.deref().isClosed(), stream.pendingSend.isEmpty(), stream.bufferedSendData, this.numRecvStreams, this.numSendStreams)
        if (stream.deref().isClosed()) {
            if (!stream.deref().isPendingResetExpiration()) {
                stream.unlink()
            }
            if (!stream.state.isScheduledReset() && stream.isCounted) {
                trace("dec_num_streams; stream={:?}", stream.id)
                // Decrement the number of active streams.
                this.decNumStreams(stream)
            }
        }
        // Release the stream if it requires releasing
        if (stream.deref().isReleased()) {
            stream.remove()
        }
    }

    /**
     * Returns the maximum number of streams that can be initiated by this
     * peer.
     */
    public open fun maxSendStreams(): Int = this.maxSendStreams

    /**
     * Returns the maximum number of streams that can be initiated by the
     * remote peer.
     */
    public open fun maxRecvStreams(): Int = this.maxRecvStreams

    public open fun decNumStreams(stream: Ptr) {
        check(stream.isCounted)
        if (this.peer.isLocalInit(stream.id)) {
            check(this.numSendStreams > 0)
            this.numSendStreams -= 1
            stream.isCounted = false
        } else {
            check(this.numRecvStreams > 0)
            this.numRecvStreams -= 1
            stream.isCounted = false
        }
    }

    public open fun decNumResetStreams() {
        check(this.numLocalResetStreams > 0)
        this.numLocalResetStreams -= 1
    }

    public open fun drop() {
        if (!panicking()) {
            check(!this.hasStreams())
        }
    }

    public companion object {
        /**
         * Create a new `Counts` using the provided configuration values.
         */
        public fun new(peer: Dyn, config: Config): Counts = Counts(peer = peer, maxSendStreams = config.initialMaxSendStreams, numSendStreams = 0, maxRecvStreams = (config.remoteMaxInitiated ?: Int.MAX_VALUE), numRecvStreams = 0, maxLocalResetStreams = config.localResetMax, numLocalResetStreams = 0, maxRemoteResetStreams = config.remoteResetMax, numRemoteResetStreams = 0, maxLocalErrorResetStreams = config.localMaxErrorResetStreams, numLocalErrorResetStreams = 0, dataFrameBudget = Budget.new(config.dataFrameBudget.resolve(null)), dataFrameBudgetIsAuto = config.dataFrameBudget.isAuto(), numRecvEmptyDataFrames = 0)
    }
}
