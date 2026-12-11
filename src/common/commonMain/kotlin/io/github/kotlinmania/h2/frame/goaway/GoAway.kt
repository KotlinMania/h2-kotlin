// port-lint: source frame/go_away.rs
package io.github.kotlinmania.h2.frame.goaway

import io.github.kotlinmania.bytes.buf.bufmut.BufMut
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.h2.frame.Error
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.head.Head
import io.github.kotlinmania.h2.frame.head.Kind
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.ops.range.Bound
import io.github.kotlinmania.rustlang.core.ops.range.RangeBounds
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.copyFromSlice
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.tracing.trace

public open class GoAway(
    internal var lastStreamId: StreamId,
    public var errorCode: Reason,
    internal var debugData: Bytes,
) {
    public open fun clone(): GoAway = GoAway(lastStreamId, errorCode, debugData)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is GoAway) return false
        if (this.lastStreamId != other.lastStreamId) return false
        if (this.errorCode != other.errorCode) return false
        if (this.debugData != other.debugData) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.lastStreamId.hashCode()
        result = 31 * result + this.errorCode.hashCode()
        result = 31 * result + this.debugData.hashCode()
        return result
    }

    public open fun lastStreamId(): StreamId = this.lastStreamId

    public open fun reason(): Reason = this.errorCode

    public open fun debugData(): Bytes = this.debugData

    public open fun <B : BufMut> encode(dst: B) {
        trace("encoding GO_AWAY; code={:?}", this.errorCode)
        val head = Head.new({ p0, p1, p2 -> Kind.GoAway(p0, p1, p2) }, 0u.toUByte(), StreamId.zero())
        head.encode(8 + this.debugData.len(), dst)
        dst.putU32(UInt.from(this.lastStreamId))
        dst.putU32(UInt.from(this.errorCode))
        dst.put(this.debugData.slice(object : RangeBounds<Int> { override fun startBound(): Bound<Int> = Bound.Unbounded(); override fun endBound(): Bound<Int> = Bound.Unbounded() }))
    }

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        val builder = debugStructNew(f, "GoAway")
        builder.field("error_code", this.errorCode)
        builder.field("last_stream_id", this.lastStreamId)
        if (!this.debugData.isEmpty()) {
            builder.field("debug_data", this.debugData)
        }
        return run {
            builder.finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }
    }

    public companion object {
        public fun new(lastStreamId: StreamId, reason: Reason): GoAway = GoAway(lastStreamId = lastStreamId, errorCode = reason, debugData = Bytes.new())

        public fun withDebugData(lastStreamId: StreamId, reason: Reason, debugData: Bytes): GoAway = GoAway(lastStreamId = lastStreamId, errorCode = reason, debugData = debugData)

        public fun load(head: Head, payload: List<UByte>): Result<GoAway, Error> {
            check(head.kind() == { p0, p1, p2 -> Kind.GoAway(p0, p1, p2) })
            // The GOAWAY frame applies to the connection, not a specific stream.
            // An endpoint MUST treat a GOAWAY frame with a stream identifier
            // other than 0x00 as a connection error (Section 5.4.1) of type
            // PROTOCOL_ERROR.
            if (!head.streamId().isZero()) {
                return Result.Err<GoAway, Error>(Error.InvalidStreamId)
            }
            if (payload.size < 8) {
                return Result.Err<GoAway, Error>(Error.BadFrameSize)
            }
            val (lastStreamId, _) = StreamId.parse(((payload).subList(0, 4)))
            val errorCode = ((payload[4 + 0].toUInt()) shl 24) or ((payload[4 + 1].toUInt()) shl 16) or ((payload[4 + 2].toUInt()) shl 8) or ((payload[4 + 3].toUInt()) shl 0)
            val debugData = Bytes.copyFromSlice(((payload).subList(8, (payload).size)))
            return Result.Ok<GoAway, Error>(GoAway(lastStreamId = lastStreamId, errorCode = Reason.from(errorCode), debugData = debugData))
        }
    }
}

public fun <B> fromFrameB(src: GoAway): Frame<B> = Frame.GoAway(src)
