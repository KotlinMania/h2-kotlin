// port-lint: source frame/data.rs
package io.github.kotlinmania.h2.frame.data

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.buf.bufmut.BufMut
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.h2.frame.Error
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.head.Head
import io.github.kotlinmania.h2.frame.head.Kind
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.h2.frame.util.debugFlags
import io.github.kotlinmania.h2.frame.util.stripPadding
import io.github.kotlinmania.h2.proto.streams.prioritize.remaining
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

/**
 * Data frame
 *
 * Data frames convey arbitrary, variable-length sequences of octets associated
 * with a stream. One or more DATA frames are used, for instance, to carry HTTP
 * request or response payloads.
 */
public open class Data<T>(
    internal var streamId: StreamId,
    public var data: T,
    public var flags: DataFlags,
    public var padLen: UByte?,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Data<*>) return false
        if (this.streamId != other.streamId) return false
        if (this.data != other.data) return false
        if (this.flags != other.flags) return false
        if (this.padLen != other.padLen) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.streamId.hashCode()
        result = 31 * result + this.data.hashCode()
        result = 31 * result + this.flags.hashCode()
        result = 31 * result + (this.padLen?.hashCode() ?: 0)
        return result
    }

    /**
     * Returns the stream identifier that this frame is associated with.
     *
     * This cannot be a zero stream identifier.
     */
    public open fun streamId(): StreamId = this.streamId

    /**
     * Gets the value of the `END_STREAM` flag for this frame.
     *
     * If true, this frame is the last that the endpoint will send for the
     * identified stream.
     *
     * Setting this flag causes the stream to enter one of the "half-closed"
     * states or the "closed" state (Section 5.1).
     */
    public open fun isEndStream(): Boolean = this.flags.isEndStream()

    /**
     * Sets the value for the `END_STREAM` flag on this frame.
     */
    public open fun setEndStream(value: Boolean) {
        if (value) {
            this.flags.setEndStream()
        } else {
            this.flags.unsetEndStream()
        }
    }

    /**
     * Returns a reference to this frame's payload.
     *
     * This does **not** include any padding that might have been originally
     * included.
     */
    public open fun payload(): T = this.data

    /**
     * Returns a mutable reference to this frame's payload.
     *
     * This does **not** include any padding that might have been originally
     * included.
     */
    public open fun payloadMut(): kotlin.reflect.KMutableProperty0<T> {
        return this::data
    }

    /**
     * Consumes `self` and returns the frame's payload.
     *
     * This does **not** include any padding that might have been originally
     * included.
     */
    public open fun intoPayload(): T = this.data

    public open fun head(): Head = Head.new(Kind.Data, UByte.from(this.flags), this.streamId)

    public open fun <U> map(f: (T) -> U): Data<U> = Data(streamId = this.streamId, data = f(this.data), flags = this.flags, padLen = this.padLen)

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        val f = debugStructNew(fmt, "Data")
        f.field("stream_id", this.streamId)
        if (!this.flags.isEmpty()) {
            f.field("flags", this.flags)
        }
        when (val matchVal = this.padLen) {
            null -> {}
            else -> {
                val padLen = matchVal
                f.field("pad_len", padLen)
            }
        }
        // `data` bytes purposefully excluded
        return run {
            f.finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }
    }

    public companion object {
        /**
         * Creates a new DATA frame.
         */
        public fun <T> new(streamId: StreamId, payload: T): Data<T> {
            check(!streamId.isZero())
            return Data(streamId = streamId, data = payload, flags = DataFlags.default(), padLen = null)
        }
    }
}

public open class DataFlags(
    public var value: UByte,
) {
    public var field0: UByte
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): DataFlags = DataFlags(value)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is DataFlags) return false
        if (this.value != other.value) return false
        return true
    }

    override fun hashCode(): Int = this.value.hashCode()

    // ===== impl DataFlags =====
    public open fun isEmpty(): Boolean = this.value == 0u.toUByte()

    public open fun isEndStream(): Boolean = this.value and END_STREAM == END_STREAM

    public open fun setEndStream() {
        this.value = this.value or END_STREAM
    }

    public open fun unsetEndStream() {
        this.value = this.value and END_STREAM.inv()
    }

    public open fun isPadded(): Boolean = this.value and PADDED == PADDED

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        debugFlags(fmt, this.value)
            .flagIf(this.isEndStream(), "END_STREAM")
            .flagIf(this.isPadded(), "PADDED")
            .finish()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<DataFlags> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "DataFlags",
                    fields = listOf(
                        FieldSpec("value", 1L, 1L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    DataFlags(
                        (PrimitiveLayouts.U8).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U8).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<DataFlags> = TYPE_LAYOUT

        public fun default(): DataFlags = DataFlags(0u)

        public fun load(bits: UByte): DataFlags = DataFlags(bits and ALL)
    }
}

public val END_STREAM: UByte = 0x1u.toUByte()

public val PADDED: UByte = 0x8u.toUByte()

public val ALL: UByte = END_STREAM or PADDED

public fun Data.Companion.load(head: Head, payload: Bytes): Result<Data<Bytes>, Error> {
    val flags = DataFlags.load(head.flag())
    // The stream identifier must not be zero
    if (head.streamId().isZero()) {
        return Result.Err<Data<Bytes>, Error>(Error.InvalidStreamId)
    }
    val padLen =
        if (flags.isPadded()) {
            val len = when (val tryResult = stripPadding(payload)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Data<Bytes>, Error>(tryResult.errValue()) }
            len
        } else {
            null
        }
    return Result.Ok<Data<Bytes>, Error>(Data(streamId = head.streamId(), data = payload, flags = flags, padLen = padLen))
}

public fun Data<Bytes>.flowControlledLen(): Int =
    when (val matchVal = this.padLen) {
        null -> {
            this.data.len()
        }
        else -> {
            val padLen = matchVal
            // if PADDED, pad length field counts too (the + 1)
            this.data.len() + padLen.toInt() + 1
        }
    }

/**
 * Encode the data frame into the `dst` buffer.
 *
 * # Panics
 *
 * Panics if `dst` cannot contain the data frame.
 */
public fun <T : Buf, U : BufMut> Data<T>.encodeChunk(dst: U) {
    val len = this.data.remaining()
    check(dst.remainingMut() >= len)
    this.head().encode(len, dst)
    dst.put(this.data)
}

public fun <T> fromFrameT(src: Data<T>): Frame<T> = Frame.Data(src)

public fun UByte.Companion.from(src: DataFlags): UByte = src.value
