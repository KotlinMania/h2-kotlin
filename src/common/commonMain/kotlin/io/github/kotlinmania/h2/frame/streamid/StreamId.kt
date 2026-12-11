// port-lint: source frame/stream_id.rs
package io.github.kotlinmania.h2.frame.streamid

import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * A stream identifier, as described in [Section 5.1.1] of RFC 7540.
 *
 * Streams are identified with an unsigned 31-bit integer. Streams
 * initiated by a client MUST use odd-numbered stream identifiers; those
 * initiated by the server MUST use even-numbered stream identifiers.  A
 * stream identifier of zero (0x0) is used for connection control
 * messages; the stream identifier of zero cannot be used to establish a
 * new stream.
 *
 * [Section 5.1.1]: https://tools.ietf.org/html/rfc7540#section-5.1.1
 */
public open class StreamId(
    public var value: UInt,
) {
    public var field0: UInt
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): StreamId = StreamId(value)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other is UInt) return this.eq(other)
        if (other !is StreamId) return false
        if (this.value != other.value) return false
        return true
    }

    override fun hashCode(): Int = this.value.hashCode()

    override fun toString(): String = "StreamId(value=$value)"

    /**
     * Returns true if this stream ID corresponds to a stream that
     * was initiated by the client.
     */
    public open fun isClientInitiated(): Boolean {
        val id = this.value
        return id != 0u && id % 2u == 1u
    }

    /**
     * Returns true if this stream ID corresponds to a stream that
     * was initiated by the server.
     */
    public open fun isServerInitiated(): Boolean {
        val id = this.value
        return id != 0u && id % 2u == 0u
    }

    /**
     * Returns true if this stream ID is zero.
     */
    public open fun isZero(): Boolean = this.value == 0u

    /**
     * Returns the next stream ID initiated by the same peer as this stream
     * ID, or an error if incrementing this stream ID would overflow the
     * maximum.
     */
    public open fun nextId(): Result<StreamId, StreamIdOverflow> {
        val next = this.value + 2u
        return if (next > StreamId.MAX.value) {
            Result.Err<StreamId, StreamIdOverflow>(StreamIdOverflow())
        } else {
            Result.Ok<StreamId, StreamIdOverflow>(StreamId(next))
        }
    }

    public open fun eq(other: UInt): Boolean = this.value == other

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<StreamId> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "StreamId",
                    fields = listOf(
                        FieldSpec("value", 4L, 4L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    StreamId(
                        (PrimitiveLayouts.U32).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U32).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<StreamId> = TYPE_LAYOUT

        /**
         * Stream ID 0.
         */
        public val ZERO: StreamId
            get() = StreamId(0u)

        /**
         * The maximum allowed stream ID.
         */
        public val MAX: StreamId
            get() = StreamId(UInt.MAX_VALUE shr 1)

        /**
         * Parse the stream ID
         */
        public fun parse(buf: List<UByte>): Pair<StreamId, Boolean> {
            val ubuf = MutableList(4) { 0u.toUByte() }
            run { val dstTmp0 = ubuf; val srcTmp0 = ((buf).subList(0, 4)); for (idxTmp0 in srcTmp0.indices) dstTmp0[idxTmp0] = srcTmp0[idxTmp0] }
            val unpacked =
                run {
                    val bytesTmp1 = ubuf
                    ((bytesTmp1[0].toUInt() shl 24) or (bytesTmp1[1].toUInt() shl 16) or (bytesTmp1[2].toUInt() shl 8) or bytesTmp1[3].toUInt())
                }
            val flag = unpacked and STREAM_ID_MASK == STREAM_ID_MASK
            // Now clear the most significant bit, as that is reserved and MUST be
            // ignored when received.
            return Pair(StreamId(unpacked and STREAM_ID_MASK.inv()), flag)
        }

        /**
         * Return a new `StreamId` for stream 0.
         */
        public fun zero(): StreamId = StreamId.ZERO

        public fun from(src: UInt): StreamId {
            check(src and STREAM_ID_MASK == 0u)
            return StreamId(src)
        }
    }
}

public open class StreamIdOverflow {
    public open fun clone(): StreamIdOverflow = StreamIdOverflow()

    override fun toString(): String = "StreamIdOverflow()"

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<StreamIdOverflow> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "StreamIdOverflow",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    StreamIdOverflow()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<StreamIdOverflow> = TYPE_LAYOUT
    }
}

public val STREAM_ID_MASK: UInt = 1u shl 31

public fun UInt.Companion.from(src: StreamId): UInt = src.value
