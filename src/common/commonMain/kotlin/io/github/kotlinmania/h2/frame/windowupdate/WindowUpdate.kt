// port-lint: source frame/window_update.rs
package io.github.kotlinmania.h2.frame.windowupdate

import io.github.kotlinmania.bytes.buf.bufmut.BufMut
import io.github.kotlinmania.h2.frame.Error
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.head.Head
import io.github.kotlinmania.h2.frame.head.Kind
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.tracing.trace

public val SIZE_INCREMENT_MASK: UInt = 1u shl 31

public open class WindowUpdate(
    internal var streamId: StreamId,
    internal var sizeIncrement: UInt,
) {
    public open fun clone(): WindowUpdate = WindowUpdate(streamId, sizeIncrement)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is WindowUpdate) return false
        if (this.streamId != other.streamId) return false
        if (this.sizeIncrement != other.sizeIncrement) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.streamId.hashCode()
        result = 31 * result + this.sizeIncrement.hashCode()
        return result
    }

    override fun toString(): String = "WindowUpdate(streamId=$streamId, sizeIncrement=$sizeIncrement)"

    public open fun streamId(): StreamId = this.streamId

    public open fun sizeIncrement(): UInt = this.sizeIncrement

    public open fun <B : BufMut> encode(dst: B) {
        trace("encoding WINDOW_UPDATE; id={:?}", this.streamId)
        val head = Head.new(Kind.WindowUpdate, 0u.toUByte(), this.streamId)
        head.encode(4, dst)
        dst.putU32(this.sizeIncrement)
    }

    public companion object {
        public fun new(streamId: StreamId, sizeIncrement: UInt): WindowUpdate = WindowUpdate(streamId = streamId, sizeIncrement = sizeIncrement)

        /**
         * Builds a `WindowUpdate` frame from a raw frame.
         */
        public fun load(head: Head, payload: List<UByte>): Result<WindowUpdate, Error> {
            check(head.kind() == Kind.WindowUpdate)
            if (payload.size != 4) {
                return Result.Err<WindowUpdate, Error>(Error.BadFrameSize)
            }
            // Clear the most significant bit, as that is reserved and MUST be ignored
            // when received.
            val sizeIncrement = ((payload[0 + 0].toUInt()) shl 24) or ((payload[0 + 1].toUInt()) shl 16) or ((payload[0 + 2].toUInt()) shl 8) or ((payload[0 + 3].toUInt()) shl 0) and SIZE_INCREMENT_MASK.inv()
            if (sizeIncrement == 0u) {
                return Result.Err<WindowUpdate, Error>(Error.InvalidWindowUpdateValue)
            }
            return Result.Ok<WindowUpdate, Error>(WindowUpdate(streamId = head.streamId(), sizeIncrement = sizeIncrement))
        }
    }
}

public fun <B> fromFrameB(src: WindowUpdate): Frame<B> = Frame.WindowUpdate(src)
