// port-lint: source proto/streams/prioritize.rs
package io.github.kotlinmania.h2.proto.streams.prioritize

import io.github.kotlinmania.bytes.buf.take.Take
import io.github.kotlinmania.bytes.buf.take.advance
import io.github.kotlinmania.bytes.buf.take.chunk
import io.github.kotlinmania.bytes.buf.take.remaining
import io.github.kotlinmania.h2.client.PushPromise
import io.github.kotlinmania.h2.codec.Codec
import io.github.kotlinmania.h2.codec.buffer
import io.github.kotlinmania.h2.codec.error.UserError
import io.github.kotlinmania.h2.codec.error.UserError.*
import io.github.kotlinmania.h2.codec.hasSendCapacity
import io.github.kotlinmania.h2.frame.Error
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.data.Data
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.frame.reset.Reset
import io.github.kotlinmania.h2.proto.MAX_WINDOW_SIZE
import io.github.kotlinmania.h2.proto.WindowSize
import io.github.kotlinmania.h2.proto.error.Initiator
import io.github.kotlinmania.h2.proto.streams.BufferStatus
import io.github.kotlinmania.h2.proto.streams.Config
import io.github.kotlinmania.h2.proto.streams.buffer.Buffer
import io.github.kotlinmania.h2.proto.streams.counts.Counts
import io.github.kotlinmania.h2.proto.streams.flowcontrol.FlowControl
import io.github.kotlinmania.h2.proto.streams.store.Key
import io.github.kotlinmania.h2.proto.streams.store.Ptr
import io.github.kotlinmania.h2.proto.streams.store.Queue
import io.github.kotlinmania.h2.proto.streams.store.Resolve
import io.github.kotlinmania.h2.proto.streams.store.Store
import io.github.kotlinmania.h2.proto.streams.stream.NextOpen
import io.github.kotlinmania.h2.proto.streams.stream.NextSend
import io.github.kotlinmania.h2.proto.streams.stream.NextSendCapacity
import io.github.kotlinmania.h2.proto.streams.streams.sendData
import io.github.kotlinmania.h2.share.StreamId
import io.github.kotlinmania.rustlang.core.cmp.Ordering
import io.github.kotlinmania.rustlang.core.cmp.min
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.mem.kmCompareValues
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.wake.Waker
import io.github.kotlinmania.tracing.trace
import io.github.kotlinmania.tracing.traceSpan

/**
 * # Warning
 *
 * Queued streams are ordered by stream ID, as we need to ensure that
 * lower-numbered streams are sent headers before higher-numbered ones.
 * This is because "idle" stream IDs – those which have been initiated but
 * have yet to receive frames – will be implicitly closed on receipt of a
 * frame on a higher stream ID. If these queues was not ordered by stream
 * IDs, some mechanism would be necessary to ensure that the lowest-numbered]
 * idle stream is opened first.
 */
public open class Prioritize internal constructor(
    pendingSendCtorArg: Queue<NextSend>,
    pendingCapacityCtorArg: Queue<NextSendCapacity>,
    pendingOpenCtorArg: Queue<NextOpen>,
    /**
     * Connection level flow control governing sent data
     */
    public var flow: FlowControl,
    /**
     * Stream ID of the last stream opened.
     */
    public var lastOpenedId: StreamId,
    /**
     * What `DATA` frame is currently being sent in the codec.
     */
    public var inFlightDataFrame: InFlightData,
    /**
     * The maximum amount of bytes a stream should buffer.
     */
    internal var maxBufferSize: Int,
) {
    /**
     * Queue of streams waiting for socket capacity to send a frame.
     */
    public var pendingSend: Queue<NextSend> = pendingSendCtorArg
        internal set

    /**
     * Queue of streams waiting for window capacity to produce data.
     */
    public var pendingCapacity: Queue<NextSendCapacity> = pendingCapacityCtorArg
        internal set

    /**
     * Streams waiting for capacity due to max concurrency
     *
     * The `SendRequest` handle is `Clone`. This enables initiating requests
     * from many tasks. However, offering this capability while supporting
     * backpressure at some level is tricky. If there are many `SendRequest`
     * handles and a single stream becomes available, which handle gets
     * assigned that stream? Maybe that handle is no longer ready to send a
     * request.
     *
     * The strategy used is to allow each `SendRequest` handle one buffered
     * request. A `SendRequest` handle is ready to send a request if it has no
     * associated buffered requests. This is the same strategy as `mpsc` in the
     * futures library.
     */
    public var pendingOpen: Queue<NextOpen> = pendingOpenCtorArg
        internal set

    override fun toString(): String = "Prioritize(pendingSend=$pendingSend, pendingCapacity=$pendingCapacity, pendingOpen=$pendingOpen, flow=$flow, lastOpenedId=$lastOpenedId, inFlightDataFrame=$inFlightDataFrame, maxBufferSize=$maxBufferSize)"

    // ===== impl Prioritize =====
    public open fun maxBufferSize(): Int = this.maxBufferSize

    /**
     * Queue a frame to be sent to the remote
     */
    public open fun <B> queueFrame(frame: Frame<B>, buffer: Buffer<Frame<B>>, stream: Ptr, task: Waker?) {
        val span = traceSpan("Prioritize::queue_frame", stream, id)
        span.enter()
        // Queue the frame in the buffer
        stream.pendingSend.pushBack(buffer, frame)
        this.scheduleSend(stream, task)
    }

    public open fun scheduleSend(stream: Ptr, task: Waker?) {
        var task1 = task
        // If the stream is waiting to be opened, nothing more to do.
        if (stream.deref().isSendReady()) {
            trace(stream, id, "schedule_send")
            // Queue the stream
            this.pendingSend.push(stream, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) })
            // Notify the connection.
            when (val matchVal = task1.also { task1 = null }) {
                null -> {}
                else -> {
                    val task2 = matchVal
                    task2.wake()
                }
            }
        }
    }

    public open fun queueOpen(stream: Ptr) {
        this.pendingOpen.push(stream, { wArg0 -> NextOpen.isQueued(wArg0) }, { wArg0 -> NextOpen.next(wArg0) }, { wArg0, wArg1 -> NextOpen.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextOpen.setQueued(wArg0, wArg1) })
    }

    /**
     * Send a data frame
     */
    public open fun <B> sendData(frame: Data<B>, buffer: Buffer<Frame<B>>, stream: Ptr, counts: Counts, task: Waker?): Result<Unit, UserError> where B : Buf {
        val sz = frame.payload().remaining()
        if (sz > MAX_WINDOW_SIZE.toInt()) {
            return Result.Err<Unit, UserError>(UserError.PayloadTooBig)
        }
        val sz1 = sz.toUInt()
        if (!stream.state.isSendStreaming()) {
            if (stream.state.isClosed()) {
                return Result.Err<Unit, UserError>(InactiveStreamId)
            } else {
                return Result.Err<Unit, UserError>(UnexpectedFrameType)
            }
        }
        // Update the buffered data counter
        stream.bufferedSendData += sz1.toInt()
        val span = traceSpan("send_data", sz1, requested = stream.requestedSendCapacity)
        span.enter()
        trace(buffered = stream.bufferedSendData)
        // Implicitly request more send capacity if not enough has been
        // requested yet.
        if ((stream.requestedSendCapacity.toInt()) < stream.bufferedSendData) {
            // Update the target requested capacity
            stream.requestedSendCapacity = minOf(stream.bufferedSendData, UInt.MAX_VALUE.toInt()).toUInt()
            // `tryAssignCapacity` will queue the stream to `pendingCapacity` if the capcaity
            // cannot be assigned at the time it is called.
            this.tryAssignCapacity(stream)
        }
        if (frame.isEndStream()) {
            stream.state.sendClose()
            this.reserveCapacity(0u, stream, counts)
        }
        trace(available, stream, sendFlow, available, buffered = stream.bufferedSendData)
        // The `stream.bufferedSendData == 0` check is here so that, if a zero
        // length data frame is queued to the front (there is no previously
        // queued data), it gets sent out immediately even if there is no
        // available send window.
        //
        // Sending out zero length data frames can be done to signal
        // end-of-stream.
        //
        if (stream.sendFlow.available() > 0 || stream.bufferedSendData == 0) {
            // The stream currently has capacity to send the data frame, so
            // queue it up and notify the connection task.
            this.queueFrame(frame.into(), buffer, stream, task)
        } else {
            // The stream has no capacity to send the frame now, save it but
            // don't notify the connection task. Once additional capacity
            // becomes available, the frame will be flushed.
            stream.pendingSend.pushBack(buffer, frame.into())
        }
        return Result.Ok<Unit, UserError>(Unit)
    }

    /**
     * Request capacity to send data
     */
    public open fun reserveCapacity(capacity: WindowSize, stream: Ptr, counts: Counts) {
        val span = traceSpan("reserve_capacity", stream, id, requested = capacity, effective = (capacity.toInt()) + stream.bufferedSendData, curr = stream.requestedSendCapacity)
        span.enter()
        // Actual capacity is `capacity` + the current amount of buffered data.
        // If it were less, then we could never send out the buffered data.
        val capacity1 = (capacity.toInt()) + stream.bufferedSendData
        when (kmCompareValues(capacity1, (stream.requestedSendCapacity.toInt())).let { cmpSign ->
            when {
                cmpSign < 0 -> Ordering.Less
                cmpSign > 0 -> Ordering.Greater
                else -> Ordering.Equal
            }
        }) {
            Ordering.Equal -> {
                // Nothing to do
            }
            Ordering.Less -> {
                // Update the target requested capacity
                stream.requestedSendCapacity = capacity1.toUInt()
                // Currently available capacity assigned to the stream
                val available = stream.sendFlow.available().asSize()
                // If the stream has more assigned capacity than requested, reclaim
                // some for the connection
                if (available.toInt() > capacity1) {
                    val diff = available - capacity1.toUInt()
                    // Note: proper error handling
                    val res = stream.sendFlow.claimCapacity(diff)
                    check(res.isOk())
                    this.assignConnectionCapacity(diff, stream, counts)
                }
            }
            Ordering.Greater -> {
                // If trying to *add* capacity, but the stream send side is closed,
                // there's nothing to be done.
                if (stream.state.isSendClosed()) {
                    return
                }
                // Update the target requested capacity
                stream.requestedSendCapacity = minOf(capacity1, UInt.MAX_VALUE.toInt()).toUInt()
                // Try to assign additional capacity to the stream. If none is
                // currently available, the stream will be queued to receive some
                // when more becomes available.
                this.tryAssignCapacity(stream)
            }
        }
    }

    public open fun recvStreamWindowUpdate(inc: WindowSize, stream: Ptr): Result<Unit, Reason> {
        val span = traceSpan("recv_stream_window_update", stream, id, stream, state, inc, flow, stream, sendFlow)
        span.enter()
        if (stream.state.isSendClosed() && stream.bufferedSendData == 0) {
            // We can't send any data, so don't bother doing anything else.
            return Result.Ok<Unit, Reason>(Unit)
        }
        // Update the stream level flow control.
        when (val tryResult = stream.sendFlow.incWindow(inc)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Reason>(tryResult.errValue())
        }
        // If the stream is waiting on additional capacity, then this will
        // assign it (if available on the connection) and notify the producer
        this.tryAssignCapacity(stream)
        return Result.Ok<Unit, Reason>(Unit)
    }

    public open fun recvConnectionWindowUpdate(inc: WindowSize, store: Store, counts: Counts): Result<Unit, Reason> {
        // Update the connection's window
        when (val tryResult = this.flow.incWindow(inc)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, Reason>(tryResult.errValue())
        }
        this.assignConnectionCapacity(inc, store, counts)
        return Result.Ok<Unit, Reason>(Unit)
    }

    /**
     * Reclaim all capacity assigned to the stream and re-assign it to the
     * connection
     */
    public open fun reclaimAllCapacity(stream: Ptr, counts: Counts) {
        val available = stream.sendFlow.available().asSize()
        if (available > 0) {
            // Note: proper error handling
            val res = stream.sendFlow.claimCapacity(available)
            check(res.isOk())
            // Re-assign all capacity to the connection
            this.assignConnectionCapacity(available, stream, counts)
        }
    }

    /**
     * Reclaim just reserved capacity, not buffered capacity, and re-assign
     * it to the connection
     */
    public open fun reclaimReservedCapacity(stream: Ptr, counts: Counts) {
        // only reclaim reserved capacity that isn't already buffered
        if (stream.sendFlow.available().asSize().toInt() > stream.bufferedSendData) {
            val reserved = stream.sendFlow.available().asSize() - stream.bufferedSendData.toUInt()
            // Panic safety: due to how `reserved` is computed it can't be greater
            // than what's available.
            stream.sendFlow.claimCapacity(reserved).expect("window size should be greater than reserved")
            this.assignConnectionCapacity(reserved, stream, counts)
        }
    }

    public open fun clearPendingCapacity(store: Store, counts: Counts) {
        val span = traceSpan("clear_pending_capacity")
        span.enter()
        while (true) {
            val matchVal = this.pendingCapacity.pop(store, { wArg0 -> NextSendCapacity.isQueued(wArg0) }, { wArg0 -> NextSendCapacity.next(wArg0) }, { wArg0, wArg1 -> NextSendCapacity.setQueued(wArg0, wArg1) }, { wArg0 -> NextSendCapacity.takeNext(wArg0) })
            if (matchVal == null) break
            val stream = matchVal
            counts.transition(stream, { _, stream1 ->
                trace(stream1, id, "clear_pending_capacity")
            })
        }
    }

    public open fun <R> assignConnectionCapacity(inc: WindowSize, store: R, counts: Counts) where R : Resolve {
        val span = traceSpan("assign_connection_capacity", inc)
        span.enter()
        // Note: proper error handling
        val res = this.flow.assignCapacity(inc)
        check(res.isOk())
        // Assign newly acquired capacity to streams pending capacity.
        while (this.flow.available() > 0) {
            val stream1 =
                when (val matchVal = this.pendingCapacity.pop(store, { wArg0 -> NextSendCapacity.isQueued(wArg0) }, { wArg0 -> NextSendCapacity.next(wArg0) }, { wArg0, wArg1 -> NextSendCapacity.setQueued(wArg0, wArg1) }, { wArg0 -> NextSendCapacity.takeNext(wArg0) })) {
                    null -> {
                        return
                    }
                    else -> {
                        val stream = matchVal
                        stream
                    }
                }
            // Streams pending capacity may have been reset before capacity
            // became available. In that case, the stream won't want any
            // capacity, and so we shouldn't "transition" on it, but just evict
            // it and continue the loop.
            if (!(stream1.state.isSendStreaming() || stream1.bufferedSendData > 0)) {
                continue
            }
            counts.transition(stream1, { _, stream2 ->
                // Try to assign capacity to the stream. This will also re-queue the
                // stream if there isn't enough connection level capacity to fulfill
                // the capacity request.
                this.tryAssignCapacity(stream2)
            })
        }
    }

    /**
     * Request capacity to send data
     */
    public open fun tryAssignCapacity(stream: Ptr) {
        // Streams over the max concurrent count should not have capacity assign to avoid starving the connection
        // capacity for open streams
        if (stream.isPendingOpen) {
            return
        }
        val totalRequested = stream.requestedSendCapacity
        // Total requested should never go below actual assigned
        // (Note: the window size can go lower than assigned)
        check(stream.sendFlow.available() <= totalRequested.toInt())
        // The amount of additional capacity that the stream requests.
        // Don't assign more than the window has available!
        val additional = min(totalRequested - stream.sendFlow.available().asSize(), stream.sendFlow.windowSize() - stream.sendFlow.available().asSize())
        val span = traceSpan("try_assign_capacity", stream, id)
        span.enter()
        trace(requested = totalRequested, additional, buffered = stream.bufferedSendData, window = stream.sendFlow.windowSize(), conn, this, flow, available)
        if (additional == 0) {
            // Nothing more to do
            return
        }
        // The stream may have been reset or closed since capacity was requested.
        if (!stream.state.isSendStreaming() && stream.bufferedSendData == 0) {
            return
        }
        // The amount of currently available capacity on the connection
        val connAvailable = this.flow.available().asSize()
        // First check if capacity is immediately available
        if (connAvailable > 0u) {
            // The amount of capacity to assign to the stream
            // Note: Should prioritization factor into this?
            val assign = minOf(connAvailable, additional)
            trace(capacity = assign, "assigning")
            // Assign the capacity to the stream
            stream.deref().assignCapacity(assign, this.maxBufferSize)
            // Claim the capacity from the connection
            // Note: proper error handling
            val res = this.flow.claimCapacity(assign)
            check(res.isOk())
        }
        trace(available, stream, sendFlow, available, requested = stream.requestedSendCapacity, buffered = stream.bufferedSendData, hasUnavailable, stream, sendFlow, hasUnavailable)
        if (stream.sendFlow.available() < stream.requestedSendCapacity.toInt() && stream.sendFlow.hasUnavailable()) {
            // The stream requires additional capacity and the stream's
            // window has available capacity, but the connection window
            // does not.
            //
            // In this case, the stream needs to be queued up for when the
            // connection has more capacity.
            this.pendingCapacity.push(stream, { wArg0 -> NextSendCapacity.isQueued(wArg0) }, { wArg0 -> NextSendCapacity.next(wArg0) }, { wArg0, wArg1 -> NextSendCapacity.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSendCapacity.setQueued(wArg0, wArg1) })
        }
        // If data is buffered and the stream is send ready, then
        // schedule the stream for execution
        if (stream.bufferedSendData > 0 && stream.deref().isSendReady()) {
            // Note: This assertion isn't *exactly* correct. There can still be
            // buffered send data while the stream's pending send queue is
            // empty. This can happen when a large data frame is in the process
            // of being **partially** sent. Once the window has been sent, the
            // data frame will be returned to the prioritization layer to be
            // re-scheduled.
            //
            // That said, it would be nice to figure out how to make this
            // assertion correctly.
            //
            // debugAssert(!stream.pendingSend.isEmpty());
            this.pendingSend.push(stream, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) })
        }
    }

    public open fun <T, B> bufferPending(buffer: Buffer<Frame<B>>, store: Store, counts: Counts, dst: Codec<T, Prioritized<B>>): Result<BufferStatus, io.github.kotlinmania.rustlang.core.io.error.Error> where T : AsyncWrite, B : Buf {
        // Reclaim any frame that has previously been written
        this.reclaimFrame(buffer, store, dst)
        // The max frame length
        val maxFrameLen = dst.maxSendFrameSize()
        trace("buffer_pending")
        while (true) {
            if (!dst.hasSendCapacity()) {
                return Result.Ok<BufferStatus, io.github.kotlinmania.rustlang.core.io.error.Error>(BufferStatus.CodecFull)
            }
            when (val matchVal = this.popPendingOpen(store, counts)) {
                null -> {}
                else -> {
                    val stream = matchVal
                    this.pendingSend.pushFront(stream, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) })
                    this.tryAssignCapacity(stream)
                }
            }
            when (val matchVal1 = this.popFrame(buffer, store, maxFrameLen, counts)) {
                null -> {
                    return Result.Ok<BufferStatus, io.github.kotlinmania.rustlang.core.io.error.Error>(BufferStatus.Complete)
                }
                else -> {
                    val frame = matchVal1
                    trace(frame, "writing")
                    check(this.inFlightDataFrame == InFlightData.Nothing)
                    if (frame is Frame.Data) {
                        val (frame1) = frame
                        this.inFlightDataFrame = InFlightData.DataFrame(frame1.payload().stream)
                    }
                    dst.buffer(frame).expect("invalid frame")
                    // Small DATA frames can be fully encoded by `buffer`,
                    // which records completion in a single codec slot. Reclaim
                    // before accepting another frame so that slot is not
                    // overwritten.
                    this.reclaimFrame(buffer, store, dst)
                }
            }
        }
    }

    public open fun <T, B> reclaimWrittenFrame(buffer: Buffer<Frame<B>>, store: Store, dst: Codec<T, Prioritized<B>>): Boolean where B : Buf = this.reclaimFrame(buffer, store, dst)

    /**
     * Tries to reclaim a pending data frame from the codec.
     *
     * Returns true if a frame was reclaimed.
     *
     * When a data frame is written to the codec, it may not be written in its
     * entirety (large chunks are split up into potentially many data frames).
     * In this case, the stream needs to be reprioritized.
     */
    public open fun <T, B> reclaimFrame(buffer: Buffer<Frame<B>>, store: Store, dst: Codec<T, Prioritized<B>>): Boolean where B : Buf {
        val span = traceSpan("try_reclaim_frame")
        span.enter()
        // First check if there are any data chunks to take back
        return when (val matchVal = dst.takeLastDataFrame()) {
            null -> {
                false
            }
            else -> {
                val frame = matchVal
                this.reclaimFrameInner(buffer, store, frame)
            }
        }
    }

    public open fun <B> reclaimFrameInner(buffer: Buffer<Frame<B>>, store: Store, frame: Data<Prioritized<B>>): Boolean where B : Buf {
        trace(frame, sz = frame.payload().inner.getRef().remaining(), "reclaimed")
        var eos = false
        val key = frame.payload().stream
        when (val matchVal = (this.inFlightDataFrame).also { this.inFlightDataFrame = InFlightData.Nothing }) {
            InFlightData.Nothing -> error("wasn't expecting a frame to reclaim")
            InFlightData.Drop -> {
                trace("not reclaiming frame for cancelled stream")
                return false
            }
            is InFlightData.DataFrame -> {
                val (k) = matchVal
                check(k == key)
            }
        }
        var frame1 =
            frame.map({ prioritized ->
                // Note: Ensure fully written
                eos = prioritized.endOfStream
                prioritized.inner.intoInner()
            })
        if (frame1.payload().hasRemaining()) {
            val stream = store.resolve(key)
            if (eos) {
                frame1.setEndStream(true)
            }
            this.pushBackFrame(frame1.into(), buffer, stream)
            return true
        }
        return false
    }

    /**
     * Push the frame to the front of the stream's deque, scheduling the
     * stream if needed.
     */
    public open fun <B> pushBackFrame(frame: Frame<B>, buffer: Buffer<Frame<B>>, stream: Ptr) {
        // Push the frame to the front of the stream's deque
        stream.pendingSend.pushFront(buffer, frame)
        // If needed, schedule the sender
        if (stream.sendFlow.available() > 0) {
            check(!stream.pendingSend.isEmpty())
            this.pendingSend.push(stream, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) })
        }
    }

    public open fun <B> clearQueue(buffer: Buffer<Frame<B>>, stream: Ptr) {
        val span = traceSpan("clear_queue", stream, id)
        span.enter()
        // Note: make this more efficient?
        while (true) {
            val matchVal = stream.pendingSend.popFront(buffer)
            if (matchVal == null) break
            val frame = matchVal
            trace(frame, "dropping")
        }
        stream.bufferedSendData = 0
        stream.requestedSendCapacity = 0
        when (val matchVal1 = this.inFlightDataFrame) {
            is InFlightData.DataFrame -> {
                val (key) = matchVal1
                if (stream.key() == key) {
                    // This stream could get cleaned up now - don't allow the buffered frame to get reclaimed.
                    this.inFlightDataFrame = InFlightData.Drop
                }
            }
            else -> {}
        }
    }

    public open fun clearPendingSend(store: Store, counts: Counts) {
        while (true) {
            val matchVal = this.pendingSend.pop(store, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) }, { wArg0 -> NextSend.takeNext(wArg0) })
            if (matchVal == null) break
            val stream = matchVal
            when (val matchVal1 = stream.state.getScheduledReset()) {
                null -> {}
                else -> {
                    val reason = matchVal1
                    stream.deref().setReset(reason, Initiator.Library)
                }
            }
            counts.transitionAfter(stream)
        }
    }

    public open fun clearPendingOpen(store: Store, counts: Counts) {
        while (true) {
            val matchVal = this.pendingOpen.pop(store, { wArg0 -> NextOpen.isQueued(wArg0) }, { wArg0 -> NextOpen.next(wArg0) }, { wArg0, wArg1 -> NextOpen.setQueued(wArg0, wArg1) }, { wArg0 -> NextOpen.takeNext(wArg0) })
            if (matchVal == null) break
            val stream = matchVal
            counts.transitionAfter(stream)
        }
    }

    public open fun <B> popFrame(buffer: Buffer<Frame<B>>, store: Store, maxLen: Int, counts: Counts): Frame<Prioritized<B>>? where B : Buf {
        val span = traceSpan("pop_frame")
        span.enter()
        while (true) {
            var stream = (this.pendingSend.pop(store, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) }, { wArg0 -> NextSend.takeNext(wArg0) }) ?: return null)
            val span1 = traceSpan("popped", stream, id, stream, state)
            span1.enter()
            trace(isPendingReset = stream.deref().isPendingResetExpiration())
            val frame3 =
                run {
                    val matchVal = stream.pendingSend.popFront(buffer)
                    when {
                        matchVal != null && matchVal is Frame.Data -> {
                            val (frame) = matchVal
                            when (val matchVal1 = stream.state.getScheduledReset()) {
                                null -> {}
                                else -> {
                                    val reason = matchVal1
                                    // If a reset is scheduled due to cancellation or
                                    // an error, discard buffered DATA and let the `None`
                                    // arm emit the RST_STREAM on the next iteration.
                                    //
                                    // NO_ERROR is excluded. Per RFC 9113 §8.1, a NO_ERROR
                                    // stream reset may only be sent after a complete
                                    // response, which requires sending all queued DATA.
                                    if (reason != Reason.NO_ERROR) {
                                        stream.pendingSend.pushFront(buffer, Frame.from(frame))
                                        this.clearQueue(buffer, stream)
                                        this.reclaimAllCapacity(stream, counts)
                                        this.pendingSend.push(stream, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) })
                                        continue
                                    }
                                }
                            }
                            // Get the amount of capacity remaining for stream's
                            // window.
                            val streamCapacity = stream.sendFlow.available()
                            val sz = frame.payload().remaining()
                            trace(sz, eos = frame.isEndStream(), window, streamCapacity, available, stream, sendFlow, available, requested = stream.requestedSendCapacity, buffered = stream.bufferedSendData, "data frame")
                            // Zero length data frames always have capacity to
                            // be sent.
                            if (sz > 0 && streamCapacity == 0) {
                                trace("stream capacity is 0")
                                // Ensure that the stream is waiting for
                                // connection level capacity
                                //
                                // Note: uncomment
                                // debugAssert(stream.isPendingSendCapacity);
                                // The stream has no more capacity, this can
                                // happen if the remote reduced the stream
                                // window. In this case, we need to buffer the
                                // frame and wait for a window update...
                                stream.pendingSend.pushFront(buffer, Frame.from(frame))
                                continue
                            }
                            // Only send up to the max frame length
                            val len = minOf(sz, maxLen)
                            // Only send up to the stream's window capacity
                            val len1 = minOf(len, streamCapacity.asSize().toInt()).toUInt()
                            // There *must* be be enough connection level
                            // capacity at this point.
                            check(len1 <= this.flow.windowSize())
                            // Check if the stream level window the peer knows is available. In some
                            // scenarios, maybe the window we know is available but the window which
                            // peer knows is not.
                            if (len1 > 0u && len1 > stream.sendFlow.windowSize()) {
                                stream.pendingSend.pushFront(buffer, Frame.from(frame))
                                continue
                            }
                            trace(len1, "sending data frame")
                            // Update the flow control
                            traceSpan("updating stream flow").inScope({
                                stream.deref().sendData(len1, this.maxBufferSize)
                                // Assign the capacity back to the connection that
                                // was just consumed from the stream in the previous
                                // line.
                                // Note: proper error handling
                                val res = this.flow.assignCapacity(len1)
                                check(res.isOk())
                            })
                            val (eos, len2) =
                                traceSpan("updating connection flow").inScope({
                                    // Note: proper error handling
                                    val res = this.flow.sendData(len1)
                                    check(res.isOk())
                                    // Wrap the frame's data payload to ensure that the
                                    // correct amount of data gets written.
                                    val eos = frame.isEndStream()
                                    val len2 = len1.toInt()
                                    if (frame.payload().remaining() > len2) {
                                        frame.setEndStream(false)
                                    }
                                    Pair(eos, len2)
                                })
                            Frame.Data(frame.map({ buf -> Prioritized(inner = buf.take(len2), endOfStream = eos, stream = stream.key()) }))
                        }
                        matchVal != null && matchVal is Frame.PushPromise -> {
                            val (pp) = matchVal
                            var pushed = stream.storeMut().findMut(pp.promisedId())!!
                            pushed.isPendingPush = false
                            // Transition stream from pendingPush to pendingOpen
                            // if possible
                            if (!pushed.pendingSend.isEmpty()) {
                                if (counts.canIncNumSendStreams()) {
                                    counts.incNumSendStreams(pushed)
                                    this.pendingSend.push(pushed, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) })
                                } else {
                                    this.queueOpen(pushed)
                                }
                            }
                            Frame.PushPromise(pp)
                        }
                        matchVal != null -> {
                            val frame1 = matchVal
                            frame1.map({
                                error("Frame::map closure will only be called on DATA frames.")
                            })
                        }
                        else -> {
                            when (val matchVal2 = stream.state.getScheduledReset()) {
                                null -> {
                                    // If the stream receives a RESET from the peer, it may have
                                    // had data buffered to be sent, but all the frames are cleared
                                    // in clearQueue(). Instead of doing O(N) traversal through queue
                                    // to remove, lets just ignore the stream here.
                                    trace("removing dangling stream from pending_send")
                                    // Since this should only happen as a consequence of `clearQueue`,
                                    // we must be in a closed state of some kind.
                                    check(stream.state.isClosed())
                                    counts.transitionAfter(stream)
                                    continue
                                }
                                else -> {
                                    val reason1 = matchVal2
                                    stream.deref().setReset(reason1, Initiator.Library)
                                    val frame2 = Frame.Reset.new(stream.id, reason1)
                                    Frame.Reset(frame2)
                                }
                            }
                        }
                    }
                }
            trace("pop_frame; frame={:?}", frame3)
            if (false && stream.state.isIdle()) {
                check(stream.id > this.lastOpenedId)
                this.lastOpenedId = stream.id
            }
            if (!stream.pendingSend.isEmpty() || stream.state.isScheduledReset()) {
                // Note: Only requeue the sender IF it is ready to send
                // the next frame. i.e. don't requeue it if the next
                // frame is a data frame and the stream does not have
                // any more capacity.
                this.pendingSend.push(stream, { wArg0 -> NextSend.isQueued(wArg0) }, { wArg0 -> NextSend.next(wArg0) }, { wArg0, wArg1 -> NextSend.setNext(wArg0, wArg1) }, { wArg0, wArg1 -> NextSend.setQueued(wArg0, wArg1) })
            }
            counts.transitionAfter(stream)
            return frame3
        }
    }

    public open fun popPendingOpen(store: Store, counts: Counts): Ptr? {
        trace("schedule_pending_open")
        // check for any pending open streams
        if (counts.canIncNumSendStreams()) {
            when (val matchVal = this.pendingOpen.pop(store, { wArg0 -> NextOpen.isQueued(wArg0) }, { wArg0 -> NextOpen.next(wArg0) }, { wArg0, wArg1 -> NextOpen.setQueued(wArg0, wArg1) }, { wArg0 -> NextOpen.takeNext(wArg0) })) {
                null -> {}
                else -> {
                    val stream = matchVal
                    trace("schedule_pending_open; stream={:?}", stream.id)
                    counts.incNumSendStreams(stream)
                    stream.deref().notifySend()
                    return stream
                }
            }
        }
        return null
    }

    public companion object {
        public operator fun invoke(
            pendingSend: Queue<NextSend>,
            pendingCapacity: Queue<NextSendCapacity>,
            pendingOpen: Queue<NextOpen>,
            flow: FlowControl,
            lastOpenedId: StreamId,
            inFlightDataFrame: InFlightData,
            maxBufferSize: Int,
        ): Prioritize = Prioritize(
            pendingSendCtorArg = pendingSend,
            pendingCapacityCtorArg = pendingCapacity,
            pendingOpenCtorArg = pendingOpen,
            flow = flow,
            lastOpenedId = lastOpenedId,
            inFlightDataFrame = inFlightDataFrame,
            maxBufferSize = maxBufferSize,
        )

        public fun new(config: Config): Prioritize {
            var flow = FlowControl.new()
            flow.incWindow(config.remoteInitWindowSz).expect("invalid initial window size")
            // Note: proper error handling
            val res = flow.assignCapacity(config.remoteInitWindowSz)
            check(res.isOk())
            trace("Prioritize::new; flow={:?}", flow)
            return Prioritize(pendingSend = Store.Queue.new(), pendingCapacity = Store.Queue.new(), pendingOpen = Store.Queue.new(), flow = flow, lastOpenedId = StreamId.ZERO, inFlightDataFrame = InFlightData.Nothing, maxBufferSize = config.localMaxBufferSize)
        }
    }
}

public sealed class InFlightData {
    /**
     * There is no `DATA` frame in flight.
     */
    public data object Nothing : InFlightData()

    /**
     * There is a `DATA` frame in flight belonging to the given stream.
     */
    public data class DataFrame(
        public var value: Key,
    ) : InFlightData()

    /**
     * There was a `DATA` frame, but the stream's queue was since cleared.
     */
    public data object Drop : InFlightData()

    public fun rustEquals(other: InFlightData): Boolean = this == other
}

public open class Prioritized<B>(
    // The buffer
    public var inner: Take<B>,
    public var endOfStream: Boolean,
    // The stream that this is associated with
    public var stream: Key,
) {
    public companion object
}

// ===== impl Prioritized =====
public fun <B> Prioritized<B>.remaining(): Int where B : Buf = this.inner.remaining()

public fun <B> Prioritized<B>.chunk(): List<UByte> where B : Buf = this.inner.chunk()

public fun <B> Prioritized<B>.chunksVectored(dst: MutableList<IoSlice>): Int where B : Buf = this.inner.chunksVectored(dst)

public fun <B> Prioritized<B>.advance(cnt: Int) where B : Buf {
    this.inner.advance(cnt)
}

public fun <B : Buf> Prioritized<B>.fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
    run {
        debugStructNew(fmt, "Prioritized")
            .field("remaining", this.inner.getRef().remaining())
            .field("end_of_stream", this.endOfStream)
            .field("stream", this.stream)
            .finish()
        Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
    }
