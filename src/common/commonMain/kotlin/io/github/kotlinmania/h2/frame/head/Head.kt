// port-lint: source frame/head.rs
package io.github.kotlinmania.h2.frame.head

import io.github.kotlinmania.bytes.buf.bufmut.BufMut
import io.github.kotlinmania.h2.frame.HEADER_LEN
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.TransparentTypeLayout
import io.github.kotlinmania.rustlang.core.mem.TypeLayout

public open class Head(
    internal var kind: Kind,
    internal var flag: UByte,
    internal var streamId: StreamId,
) {
    public open fun clone(): Head = Head(kind, flag, streamId)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Head) return false
        if (this.kind != other.kind) return false
        if (this.flag != other.flag) return false
        if (this.streamId != other.streamId) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.kind.hashCode()
        result = 31 * result + this.flag.hashCode()
        result = 31 * result + this.streamId.hashCode()
        return result
    }

    override fun toString(): String = "Head(kind=$kind, flag=$flag, streamId=$streamId)"

    // ===== impl Head =====
    public open fun streamId(): StreamId = this.streamId

    public open fun kind(): Kind = this.kind

    public open fun flag(): UByte = this.flag

    public open fun encodeLen(): Int = HEADER_LEN

    public open fun <T : BufMut> encode(payloadLen: Int, dst: T) {
        check(this.encodeLen() <= dst.remainingMut())
        dst.putUint(payloadLen.toULong(), 3)
        dst.putU8(this.kind.toUByte())
        dst.putU8(this.flag)
        dst.putU32(UInt.from(this.streamId))
    }

    public companion object {
        public fun new(kind: Kind, flag: UByte, streamId: StreamId): Head = Head(kind = kind, flag = flag, streamId = streamId)

        /**
         * Parse an HTTP/2 frame header
         */
        public fun parse(header: List<UByte>): Head {
            val (streamId, _) = StreamId.parse(((header).subList(5, (header).size)))
            return Head(kind = Kind.new(header[3]), flag = header[4], streamId = streamId)
        }
    }
}

public sealed class Kind(
    public val value: UByte,
) {
    public data object Data : Kind(0u.toUByte())
    public data object Headers : Kind(1u.toUByte())
    public data object Priority : Kind(2u.toUByte())
    public data object Reset : Kind(3u.toUByte())
    public data object Settings : Kind(4u.toUByte())
    public data object PushPromise : Kind(5u.toUByte())
    public data object Ping : Kind(6u.toUByte())
    public data object GoAway : Kind(7u.toUByte())
    public data object WindowUpdate : Kind(8u.toUByte())
    public data object Continuation : Kind(9u.toUByte())
    public data object Unknown : Kind((Continuation.value + 1u).toUByte())

    public fun rustEquals(other: Kind): Boolean = this == other

    public fun toByte(): Byte = value.toByte()

    public fun toUByte(): UByte = value

    public fun toShort(): Short = value.toShort()

    public fun toUShort(): UShort = value.toUShort()

    public fun toInt(): Int = value.toInt()

    public fun toUInt(): UInt = value.toUInt()

    public fun toLong(): Long = value.toLong()

    public fun toULong(): ULong = value.toULong()

    public companion object {
        public fun typeLayout(): TypeLayout<Kind> =
            TransparentTypeLayout<Kind, UByte>(PrimitiveLayouts.U8, { discriminant ->
                when (discriminant) {
                    Kind.Data.value -> Kind.Data
                    Kind.Headers.value -> Kind.Headers
                    Kind.Priority.value -> Kind.Priority
                    Kind.Reset.value -> Kind.Reset
                    Kind.Settings.value -> Kind.Settings
                    Kind.PushPromise.value -> Kind.PushPromise
                    Kind.Ping.value -> Kind.Ping
                    Kind.GoAway.value -> Kind.GoAway
                    Kind.WindowUpdate.value -> Kind.WindowUpdate
                    Kind.Continuation.value -> Kind.Continuation
                    Kind.Unknown.value -> Kind.Unknown
                    else -> throw IllegalArgumentException("Invalid Kind discriminant: " + discriminant)
                }
            }, { it.value })

        // ===== impl Kind =====
        public fun new(byte: UByte): Kind =
            when (byte) {
                0u.toUByte() -> Kind.Data
                1u.toUByte() -> Kind.Headers
                2u.toUByte() -> Kind.Priority
                3u.toUByte() -> { p0, p1, p2 -> Kind.Reset(p0, p1, p2) }
                4u.toUByte() -> Kind.Settings
                5u.toUByte() -> Kind.PushPromise
                6u.toUByte() -> Kind.Ping
                7u.toUByte() -> { p0, p1, p2 -> Kind.GoAway(p0, p1, p2) }
                8u.toUByte() -> Kind.WindowUpdate
                9u.toUByte() -> Kind.Continuation
                else -> Kind.Unknown
            }
    }
}
