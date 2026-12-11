// port-lint: source codec/framed_read.rs
package io.github.kotlinmania.h2.codec.framedread

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.futurescore.Stream
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.HEADER_LEN
import io.github.kotlinmania.h2.frame.data.Data
import io.github.kotlinmania.h2.frame.data.load
import io.github.kotlinmania.h2.frame.goaway.GoAway
import io.github.kotlinmania.h2.frame.head.Head
import io.github.kotlinmania.h2.frame.head.Kind
import io.github.kotlinmania.h2.frame.headers.fromFrameT
import io.github.kotlinmania.h2.frame.ping.Ping
import io.github.kotlinmania.h2.frame.priority.Priority
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.frame.reset.Reset
import io.github.kotlinmania.h2.frame.settings.DEFAULT_MAX_FRAME_SIZE
import io.github.kotlinmania.h2.frame.settings.DEFAULT_SETTINGS_HEADER_TABLE_SIZE
import io.github.kotlinmania.h2.frame.settings.MAX_MAX_FRAME_SIZE
import io.github.kotlinmania.h2.frame.settings.Settings
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.h2.frame.windowupdate.WindowUpdate
import io.github.kotlinmania.h2.hpack.decoder.Decoder
import io.github.kotlinmania.h2.hpack.decoder.DecoderError
import io.github.kotlinmania.h2.proto.error.Error
import io.github.kotlinmania.h2.proto.streams.prioritize.advance
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.num.saturatingAdd
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokioutil.codec.LengthDelimitedCodec
import io.github.kotlinmania.tokioutil.codec.LengthDelimitedCodecError
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.trace
import io.github.kotlinmania.tracing.traceSpan
import io.github.kotlinmania.tokioutil.codec.FramedRead as InnerFramedRead

public typealias Item = Result<Frame<Bytes>, Error>

// 16 MB "sane default" taken from golang http2
public val DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE: Int = 16 shl 20

public val MAX_FIELDS_HINT: Int = 64

public open class FramedRead<T> internal constructor(
    innerCtorArg: InnerFramedRead<T, LengthDelimitedCodec>,
    public var decoder: FrameDecoder,
) {
    public var inner: InnerFramedRead<T, LengthDelimitedCodec> = innerCtorArg
        internal set

    override fun toString(): String = "FramedRead(inner=$inner, decoder=$decoder)"

    public open fun getRef(): T = this.inner.getRef()

    public open fun getMut(): T = this.inner.getMut()

    /**
     * Returns the current max frame size setting
     */
    public open fun maxFrameSize(): Int = this.inner.decoder().maxFrameLength()

    /**
     * Updates the max frame size setting.
     *
     * Must be within 16,384 and 16,777,215.
     */
    public open fun setMaxFrameSize(value: Int) {
        check(DEFAULT_MAX_FRAME_SIZE.toInt() <= value && value <= MAX_MAX_FRAME_SIZE.toInt())
        this.inner.decoderMut().setMaxFrameLength(value)
        // Update max CONTINUATION frames too, since its based on this
        this.decoder.setMaxFrameSize(value)
    }

    /**
     * Update the max header list size setting.
     */
    public open fun setMaxHeaderListSize(value: Int) {
        this.decoder.setMaxHeaderListSize(value, this.maxFrameSize())
    }

    /**
     * Update the header table size setting.
     */
    public open fun setHeaderTableSize(value: Int) {
        this.decoder.setHeaderTableSize(value)
    }

    public companion object {
        public operator fun <T> invoke(
            inner: InnerFramedRead<T, LengthDelimitedCodec>,
            decoder: FrameDecoder,
        ): FramedRead<T> = FramedRead<T>(
            innerCtorArg = inner,
            decoder = decoder,
        )

        public fun <T> new(inner: InnerFramedRead<T, LengthDelimitedCodec>): FramedRead<T> {
            val decoder = FrameDecoder.new(inner.decoder().maxFrameLength())
            return FramedRead(inner = inner, decoder = decoder)
        }
    }
}

public open class FrameDecoder(
    // hpack decoder state
    public var hpack: Decoder,
    @set:kotlin.jvm.JvmName("assignMaxHeaderListSizeField") public var maxHeaderListSize: Int,
    public var maxContinuationFrames: Int,
    /**
     * Moving average of the field count of recent header blocks, used to
     * size the next block's `HeaderMap` so decoding it doesn't rehash.
     */
    public var fieldsHint: Int,
    public var partial: Partial?,
) {
    override fun toString(): String = "FrameDecoder(hpack=$hpack, maxHeaderListSize=$maxHeaderListSize, maxContinuationFrames=$maxContinuationFrames, fieldsHint=$fieldsHint, partial=$partial)"

    public open fun updateFieldsHint(len: Int) {
        // The newest block weighs 1/4. Rounding up keeps a steady count from
        // decaying, and the cap bounds what one huge block makes later ones reserve.
        val len1 = minOf(len, MAX_FIELDS_HINT)
        this.fieldsHint = (this.fieldsHint * 3 + len1 + 3) / 4
    }

    public open fun setMaxFrameSize(value: Int) {
        this.maxContinuationFrames = calcMaxContinuationFrames(this.maxHeaderListSize, value)
    }

    public open fun setMaxHeaderListSize(value: Int, maxFrameSize: Int) {
        this.maxHeaderListSize = value
        // Update max CONTINUATION frames too, since its based on this
        this.maxContinuationFrames = calcMaxContinuationFrames(value, maxFrameSize)
    }

    public open fun setHeaderTableSize(value: Int) {
        this.hpack.queueSizeUpdate(value)
    }

    public open fun decode(bytes: BytesMut): Result<Frame<Bytes>?, Error> = decodeFrame(this, bytes)

    public companion object {
        public fun new(maxFrameSize: Int): FrameDecoder {
            val maxHeaderListSize = DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE
            return FrameDecoder(hpack = Decoder.new(DEFAULT_SETTINGS_HEADER_TABLE_SIZE), maxHeaderListSize = maxHeaderListSize, maxContinuationFrames = calcMaxContinuationFrames(maxHeaderListSize, maxFrameSize), fieldsHint = 0, partial = null)
        }
    }
}

/**
 * Partially loaded headers frame
 */
public open class Partial(
    /**
     * Empty frame
     */
    public var frame: Continuable,
    /**
     * Partial header payload
     */
    public var buf: BytesMut,
    public var continuationFramesCount: Int,
) {
    override fun toString(): String = "Partial(frame=$frame, buf=$buf, continuationFramesCount=$continuationFramesCount)"

    public companion object
}

public sealed class Continuable {
    public data class Headers(
        public var value: io.github.kotlinmania.h2.frame.headers.Headers,
    ) : Continuable()
    public data class PushPromise(
        public var value: io.github.kotlinmania.h2.frame.headers.PushPromise,
    ) : Continuable()

    // ===== impl Continuable =====
    public open fun streamId(): StreamId =
        when (this) {
            is Continuable.Headers -> {
                val (h) = this
                h.streamId()
            }
            is Continuable.PushPromise -> {
                val (p) = this
                p.streamId()
            }
        }

    public open fun isOverSize(): Boolean =
        when (this) {
            is Continuable.Headers -> {
                val (h) = this
                h.isOverSize()
            }
            is Continuable.PushPromise -> {
                val (p) = this
                p.isOverSize()
            }
        }

    public open fun loadHpack(src: BytesMut, maxHeaderListSize: Int, decoder: Decoder): Result<Unit, io.github.kotlinmania.h2.frame.Error> =
        when (this) {
            is Continuable.Headers -> {
                val (h) = this
                h.loadHpack(src, maxHeaderListSize, decoder)
            }
            is Continuable.PushPromise -> {
                val (p) = this
                p.loadHpack(src, maxHeaderListSize, decoder)
            }
        }
}

internal fun calcMaxContinuationFrames(headerMax: Int, frameMax: Int): Int {
    // At least this many frames needed to use max header list size
    val minFramesForList = maxOf((headerMax / frameMax), 1)
    // Some padding for imperfectly packed frames
    // 25% without floats
    val padding = minFramesForList shr 2
    return maxOf(minFramesForList.saturatingAdd(padding), 5)
}

/**
 * Decodes a frame.
 *
 * This function is intentionally de-generified and outlined because it is very large.
 */
internal fun decodeFrame(decoder: FrameDecoder, bytes: BytesMut): Result<Frame<Bytes>?, Error> {
    val span = traceSpan("FramedRead::decode_frame", offset = bytes.len())
    span.enter()
    trace("decoding frame from {}B", bytes.len())
    // Parse the head
    val head = Head.parse(bytes)
    if (decoder.partial != null && head.kind() != Kind.Continuation) {
        debug("connection error PROTOCOL_ERROR -- {};", "expected CONTINUATION, got ${head.kind()}")
        return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
    }
    val kind = head.kind()
    trace(frame, kind, kind)
    val frame3 =
        when (kind) {
            Kind.Settings -> {
                val res = Settings.load(head, bytes[HEADER_LEN until bytes.size])
                when (val tryResult = res.mapErr({ e ->
                    debug("connection error PROTOCOL_ERROR -- {};", "failed to load SETTINGS frame; err=$e")
                    Error.libraryGoAway(Reason.PROTOCOL_ERROR)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Frame<Bytes>?, Error>(tryResult.errValue()) }
                    .into()
            }
            Kind.Ping -> {
                val res1 = Ping.load(head, bytes[HEADER_LEN until bytes.size])
                when (val tryResult = res1.mapErr({ e ->
                    debug("connection error PROTOCOL_ERROR -- {};", "failed to load PING frame; err=$e")
                    Error.libraryGoAway(Reason.PROTOCOL_ERROR)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Frame<Bytes>?, Error>(tryResult.errValue()) }
                    .into()
            }
            Kind.WindowUpdate -> {
                val res2 = WindowUpdate.load(head, bytes[HEADER_LEN until bytes.size])
                when (val tryResult = res2.mapErr({ e ->
                    debug("connection error PROTOCOL_ERROR -- {};", "failed to load WINDOW_UPDATE frame; err=$e")
                    Error.libraryGoAway(Reason.PROTOCOL_ERROR)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Frame<Bytes>?, Error>(tryResult.errValue()) }
                    .into()
            }
            Kind.Data -> {
                bytes.advance(HEADER_LEN)
                val res3 = Data.load(head, bytes.freeze())
                // Note: Should this always be connection level? Probably not...
                when (val tryResult = res3.mapErr({ e ->
                    debug("connection error PROTOCOL_ERROR -- {};", "failed to load DATA frame; err=$e")
                    Error.libraryGoAway(Reason.PROTOCOL_ERROR)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Frame<Bytes>?, Error>(tryResult.errValue()) }
                    .into()
            }
            Kind.Headers -> {
                bytes.advance(HEADER_LEN)
                var (frame, payload) =
                    run {
                        val matchVal = io.github.kotlinmania.h2.frame.headers.Headers.load(head, bytes, decoder.fieldsHint)
                        when {
                            matchVal is Result.Ok -> {
                                val res4 = matchVal.okValue()
                                res4
                            }
                            matchVal is Result.Err && matchVal.errValue() == io.github.kotlinmania.h2.frame.Error.InvalidDependencyId -> {
                                debug("stream error PROTOCOL_ERROR -- {};", "invalid HEADERS dependency ID")
                                return Result.Err<Frame<Bytes>?, Error>(Error.libraryReset(head.streamId(), Reason.PROTOCOL_ERROR))
                            }
                            matchVal is Result.Err -> {
                                val e = matchVal.errValue()
                                debug("connection error PROTOCOL_ERROR -- {};", "failed to load frame; err=$e")
                                return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                            }
                            else -> error("unreachable")
                        }
                    }
                val isEndHeaders = frame.isEndHeaders()
                run {
                    val matchVal1 = frame.loadHpack(payload, decoder.maxHeaderListSize, decoder.hpack)
                    when {
                        matchVal1 is Result.Ok -> {}
                        matchVal1 is Result.Err && matchVal1.errValue() is io.github.kotlinmania.h2.frame.Error.Hpack && (matchVal1.errValue() as io.github.kotlinmania.h2.frame.Error.Hpack).value is DecoderError.NeedMore && !isEndHeaders -> {}
                        matchVal1 is Result.Err && matchVal1.errValue() == io.github.kotlinmania.h2.frame.Error.MalformedMessage -> {
                            val id = head.streamId()
                            debug("stream error PROTOCOL_ERROR -- {};", "malformed header block; stream=$id")
                            return Result.Err<Frame<Bytes>?, Error>(Error.libraryReset(id, Reason.PROTOCOL_ERROR))
                        }
                        matchVal1 is Result.Err && matchVal1.errValue() == io.github.kotlinmania.h2.frame.Error.HeaderListWayTooLarge -> {
                            debug("connection error PROTOCOL_ERROR -- {};", "decoded header list size over abuse limit")
                            return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAwayData(Reason.ENHANCE_YOUR_CALM, "header_list_way_too_large"))
                        }
                        matchVal1 is Result.Err -> {
                            val e1 = matchVal1.errValue()
                            debug("connection error PROTOCOL_ERROR -- {};", "failed HPACK decoding; err=$e1")
                            return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                        }
                        else -> error("unreachable")
                    }
                }
                if (isEndHeaders) {
                    frame.into()
                } else {
                    trace("loaded partial header block")
                    decoder.partial = Partial(frame = Continuable.Headers(frame), buf = payload, continuationFramesCount = 0)
                    return Result.Ok<Frame<Bytes>?, Error>(null)
                }
            }
            Kind.Reset -> {
                val res5 = Reset.load(head, bytes[HEADER_LEN until bytes.size])
                when (val tryResult = res5.mapErr({ e2 ->
                    debug("connection error PROTOCOL_ERROR -- {};", "failed to load RESET frame; err=$e2")
                    Error.libraryGoAway(Reason.PROTOCOL_ERROR)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Frame<Bytes>?, Error>(tryResult.errValue()) }
                    .into()
            }
            Kind.GoAway -> {
                val res6 = GoAway.load(head, bytes[HEADER_LEN until bytes.size])
                when (val tryResult = res6.mapErr({ e2 ->
                    debug("connection error PROTOCOL_ERROR -- {};", "failed to load GO_AWAY frame; err=$e2")
                    Error.libraryGoAway(Reason.PROTOCOL_ERROR)
                })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Frame<Bytes>?, Error>(tryResult.errValue()) }
                    .into()
            }
            Kind.PushPromise -> {
                bytes.advance(HEADER_LEN)
                var (frame1, payload1) =
                    run {
                        val matchVal2 = io.github.kotlinmania.h2.frame.headers.PushPromise.load(head, bytes, decoder.fieldsHint)
                        when {
                            matchVal2 is Result.Ok -> {
                                val res7 = matchVal2.okValue()
                                res7
                            }
                            matchVal2 is Result.Err && matchVal2.errValue() == io.github.kotlinmania.h2.frame.Error.InvalidDependencyId -> {
                                debug("stream error PROTOCOL_ERROR -- {};", "invalid HEADERS dependency ID")
                                return Result.Err<Frame<Bytes>?, Error>(Error.libraryReset(head.streamId(), Reason.PROTOCOL_ERROR))
                            }
                            matchVal2 is Result.Err -> {
                                val e2 = matchVal2.errValue()
                                debug("connection error PROTOCOL_ERROR -- {};", "failed to load frame; err=$e2")
                                return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                            }
                            else -> error("unreachable")
                        }
                    }
                val isEndHeaders1 = frame1.isEndHeaders()
                run {
                    val matchVal3 = frame1.loadHpack(payload1, decoder.maxHeaderListSize, decoder.hpack)
                    when {
                        matchVal3 is Result.Ok -> {}
                        matchVal3 is Result.Err && matchVal3.errValue() is io.github.kotlinmania.h2.frame.Error.Hpack && (matchVal3.errValue() as io.github.kotlinmania.h2.frame.Error.Hpack).value is DecoderError.NeedMore && !isEndHeaders1 -> {}
                        matchVal3 is Result.Err && matchVal3.errValue() == io.github.kotlinmania.h2.frame.Error.MalformedMessage -> {
                            val id1 = head.streamId()
                            debug("stream error PROTOCOL_ERROR -- {};", "malformed header block; stream=$id1")
                            return Result.Err<Frame<Bytes>?, Error>(Error.libraryReset(id1, Reason.PROTOCOL_ERROR))
                        }
                        matchVal3 is Result.Err && matchVal3.errValue() == io.github.kotlinmania.h2.frame.Error.HeaderListWayTooLarge -> {
                            debug("connection error PROTOCOL_ERROR -- {};", "decoded header list size over abuse limit")
                            return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAwayData(Reason.ENHANCE_YOUR_CALM, "header_list_way_too_large"))
                        }
                        matchVal3 is Result.Err -> {
                            val e3 = matchVal3.errValue()
                            debug("connection error PROTOCOL_ERROR -- {};", "failed HPACK decoding; err=$e3")
                            return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                        }
                        else -> error("unreachable")
                    }
                }
                if (isEndHeaders1) {
                    frame1.into()
                } else {
                    trace("loaded partial header block")
                    decoder.partial = Partial(frame = Continuable.PushPromise(frame1), buf = payload1, continuationFramesCount = 0)
                    return Result.Ok<Frame<Bytes>?, Error>(null)
                }
            }
            Kind.Priority -> {
                if (head.streamId() == 0) {
                    debug("connection error PROTOCOL_ERROR -- {};", "invalid stream ID 0")
                    return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                }
                run {
                    val matchVal4 = Priority.load(head, bytes[HEADER_LEN until bytes.size])
                    when {
                        matchVal4 is Result.Ok -> {
                            val frame2 = matchVal4.okValue()
                            frame2.into()
                        }
                        matchVal4 is Result.Err && matchVal4.errValue() == io.github.kotlinmania.h2.frame.Error.InvalidDependencyId -> {
                            // A stream cannot depend on itself. An endpoint MUST
                            // treat this as a stream error (Section 5.4.2) of type
                            // `PROTOCOL_ERROR`.
                            val id2 = head.streamId()
                            debug("stream error PROTOCOL_ERROR -- {};", "PRIORITY invalid dependency ID; stream=$id2")
                            return Result.Err<Frame<Bytes>?, Error>(Error.libraryReset(id2, Reason.PROTOCOL_ERROR))
                        }
                        matchVal4 is Result.Err -> {
                            val e4 = matchVal4.errValue()
                            debug("connection error PROTOCOL_ERROR -- {};", "failed to load PRIORITY frame; err=$e4;")
                            return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                        }
                        else -> error("unreachable")
                    }
                }
            }
            Kind.Continuation -> {
                val isEndHeaders2 = (head.flag() and 0x4u.toUByte()) == 0x4u.toUByte()
                var partial1 =
                    when (val matchVal5 = decoder.partial.also { decoder.partial = null }) {
                        null -> {
                            debug("connection error PROTOCOL_ERROR -- {};", "received unexpected CONTINUATION frame")
                            return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                        }
                        else -> {
                            val partial = matchVal5
                            partial
                        }
                    }
                // The stream identifiers must match
                if (partial1.frame.streamId() != head.streamId()) {
                    debug("connection error PROTOCOL_ERROR -- {};", "CONTINUATION frame stream ID does not match previous frame stream ID")
                    return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                }
                // Check for CONTINUATION flood
                if (isEndHeaders2) {
                    partial1.continuationFramesCount = 0
                } else {
                    val cnt = partial1.continuationFramesCount + 1
                    if (cnt > decoder.maxContinuationFrames) {
                        debug("too_many_continuations, max = {}", decoder.maxContinuationFrames)
                        return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAwayData(Reason.ENHANCE_YOUR_CALM, "too_many_continuations"))
                    } else {
                        partial1.continuationFramesCount = cnt
                    }
                }
                // Extend the buf
                if (partial1.buf.isEmpty()) {
                    partial1.buf = bytes.splitOff(HEADER_LEN)
                } else {
                    if (partial1.frame.isOverSize()) {
                        // If there was left over bytes previously, they may be
                        // needed to continue decoding, even though we will
                        // be ignoring this frame. This is done to keep the HPACK
                        // decoder state up-to-date.
                        //
                        // Still, we need to be careful, because if a malicious
                        // attacker were to try to send a gigantic string, such
                        // that it fits over multiple header blocks, we could
                        // grow memory uncontrollably again, and that'd be a shame.
                        //
                        // Instead, we use a simple heuristic to determine if
                        // we should continue to ignore decoding, or to tell
                        // the attacker to go away.
                        if (partial1.buf.len() + bytes.len() > decoder.maxHeaderListSize) {
                            debug("connection error PROTOCOL_ERROR -- {};", "CONTINUATION frame header block size over ignorable limit")
                            return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAway(Reason.COMPRESSION_ERROR))
                        }
                    }
                    partial1.buf.extendFromSlice(bytes[HEADER_LEN until bytes.size])
                }
                run {
                    val matchVal6 = partial1.frame.loadHpack(partial1.buf, decoder.maxHeaderListSize, decoder.hpack)
                    when {
                        matchVal6 is Result.Ok -> {}
                        matchVal6 is Result.Err && matchVal6.errValue() is io.github.kotlinmania.h2.frame.Error.Hpack && (matchVal6.errValue() as io.github.kotlinmania.h2.frame.Error.Hpack).value is DecoderError.NeedMore && !isEndHeaders2 -> {}
                        matchVal6 is Result.Err && matchVal6.errValue() == io.github.kotlinmania.h2.frame.Error.MalformedMessage -> {
                            val id3 = head.streamId()
                            debug("stream error PROTOCOL_ERROR -- {};", "malformed CONTINUATION frame; stream=$id3")
                            return Result.Err<Frame<Bytes>?, Error>(Error.libraryReset(id3, Reason.PROTOCOL_ERROR))
                        }
                        matchVal6 is Result.Err && matchVal6.errValue() == io.github.kotlinmania.h2.frame.Error.HeaderListWayTooLarge -> {
                            debug("connection error PROTOCOL_ERROR -- {};", "decoded CONTINUATION header list size over abuse limit")
                            return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAwayData(Reason.ENHANCE_YOUR_CALM, "header_list_way_too_large"))
                        }
                        matchVal6 is Result.Err -> {
                            val e5 = matchVal6.errValue()
                            debug("connection error PROTOCOL_ERROR -- {};", "failed HPACK decoding; err=$e5")
                            return Result.Err<Frame<Bytes>?, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                        }
                        else -> error("unreachable")
                    }
                }
                if (isEndHeaders2) {
                    partial1.frame.into()
                } else {
                    decoder.partial = partial1
                    return Result.Ok<Frame<Bytes>?, Error>(null)
                }
            }
            Kind.Unknown -> {
                // Unknown frames are ignored
                return Result.Ok<Frame<Bytes>?, Error>(null)
            }
        }
    if (frame3 is Frame.Headers) {
        val (headers) = frame3
        decoder.updateFieldsHint(headers.fields().keysLen())
    }
    return Result.Ok<Frame<Bytes>?, Error>(frame3)
}

public fun <T> FramedRead<T>.pollNext(cx: Context): Poll<Result<Frame<Bytes>, Error>?> where T : AsyncRead {
    val span = traceSpan("FramedRead::poll_next")
    span.enter()
    while (true) {
        trace("poll")
        val bytes1 =
            when (val matchVal1 = when (val matchVal = Pin.new(this.inner).pollNext(cx)) {
                is Poll.Ready -> {
                    val (r) = matchVal
                    r
                }
                Poll.Pending -> {
                    return Poll.Pending
                }
            }) {
                is Result.Ok -> {
                    val bytes = matchVal1.okValue()
                    bytes
                }
                is Result.Err -> {
                    val e = matchVal1.errValue()
                    return Poll.Ready(Result.Err(mapErr(e)))
                }
                null -> {
                    return Poll.Ready(null)
                }
            }
        trace(read.bytes = bytes1.len())
        when (val matchVal2 = when (val tryResult = this.decoder.decode(bytes1)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
            null -> {}
            else -> {
                val frame = matchVal2
                debug(frame, "received")
                return Poll.Ready(Result.Ok(frame))
            }
        }
    }
}

internal fun mapErr(err: io.github.kotlinmania.rustlang.core.io.error.Error): Error {
    if (err.kind() == ErrorKind.InvalidData) {
        when (val matchVal = err.getRef()) {
            null -> {}
            else -> {
                val custom = matchVal
                if ((custom is LengthDelimitedCodecError)) {
                    return Error.libraryGoAway(Reason.FRAME_SIZE_ERROR)
                }
            }
        }
    }
    return Error.from(err)
}

public fun <T> fromFrameT(cont: Continuable): Frame<T> =
    when (cont) {
        is Continuable.Headers -> {
            val (headers) = cont
            headers.setEndHeaders()
            Frame.from(headers)
        }
        is Continuable.PushPromise -> {
            val (push) = cont
            push.setEndHeaders()
            fromFrameT(push)
        }
    }
