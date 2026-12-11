// port-lint: source frame/reset.rs
package io.github.kotlinmania.h2.frame.reset

import io.github.kotlinmania.bytes.buf.bufmut.BufMut
import io.github.kotlinmania.h2.frame.Error
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.head.Head
import io.github.kotlinmania.h2.frame.head.Kind
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.tracing.trace

public open class Reset(
    internal var streamId: StreamId,
    public var errorCode: Reason,
) {
    public open fun clone(): Reset = Reset(streamId, errorCode)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Reset) return false
        if (this.streamId != other.streamId) return false
        if (this.errorCode != other.errorCode) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.streamId.hashCode()
        result = 31 * result + this.errorCode.hashCode()
        return result
    }

    override fun toString(): String = "Reset(streamId=$streamId, errorCode=$errorCode)"

    public open fun streamId(): StreamId = this.streamId

    public open fun reason(): Reason = this.errorCode

    public open fun <B : BufMut> encode(dst: B) {
        trace("encoding RESET; id={:?} code={:?}", this.streamId, this.errorCode)
        val head = Head.new({ p0, p1, p2 -> Kind.Reset(p0, p1, p2) }, 0u.toUByte(), this.streamId)
        head.encode(4, dst)
        dst.putU32(UInt.from(this.errorCode))
    }

    public companion object {
        public fun new(streamId: StreamId, error: Reason): Reset = Reset(streamId = streamId, errorCode = error)

        public fun load(head: Head, payload: List<UByte>): Result<Reset, Error> {
            if (payload.size != 4) {
                return Result.Err<Reset, Error>(Error.InvalidPayloadLength)
            }
            val errorCode = ((payload[0 + 0].toUInt()) shl 24) or ((payload[0 + 1].toUInt()) shl 16) or ((payload[0 + 2].toUInt()) shl 8) or ((payload[0 + 3].toUInt()) shl 0)
            return Result.Ok<Reset, Error>(Reset(streamId = head.streamId(), errorCode = Reason.from(errorCode)))
        }
    }
}

public fun <B> fromFrameB(src: Reset): Frame<B> = Frame.Reset(src)
