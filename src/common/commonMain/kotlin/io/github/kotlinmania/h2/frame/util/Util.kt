// port-lint: source frame/util.rs
package io.github.kotlinmania.h2.frame.util

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.h2.frame.Error
import io.github.kotlinmania.h2.proto.streams.prioritize.advance
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

/**
 * Strip padding from the given payload.
 *
 * It is assumed that the frame had the padded flag set. This means that the
 * first byte is the length of the padding with that many
 * 0 bytes expected to follow the actual payload.
 *
 * # Returns
 *
 * A slice of the given payload where the actual one is found and the length
 * of the padding.
 *
 * If the padded payload is invalid (e.g. the length of the padding is equal
 * to the total length), returns `None`.
 */
public fun stripPadding(payload: Bytes): Result<UByte, Error> {
    val payloadLen = payload.len()
    if (payloadLen == 0) {
        // If this is the case, the frame is invalid as no padding length can be
        // extracted, even though the frame should be padded.
        return Result.Err<UByte, Error>(Error.TooMuchPadding)
    }
    val padLen = payload[0].toInt()
    if (padLen >= payloadLen) {
        // This is invalid: the padding length MUST be less than the
        // total frame size.
        return Result.Err<UByte, Error>(Error.TooMuchPadding)
    }
    payload.advance(1)
    payload.truncate(payloadLen - padLen - 1)
    return Result.Ok<UByte, Error>(padLen.toUByte())
}

public fun debugFlags(fmt: StringBuilder, bits: UByte): DebugFlags {
    val result = fmt.append("($bits")
    return DebugFlags(fmt = fmt, result = result, started = false)
}

public open class DebugFlags internal constructor(
    public var fmt: StringBuilder,
    resultCtorArg: Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>,
    public var started: Boolean,
) {
    public var result: Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = resultCtorArg
        internal set

    public open fun flagIf(enabled: Boolean, name: String): DebugFlags {
        if (enabled) {
            this.result = this.result.andThen({
                val prefix =
                    if (this.started) {
                        " | "
                    } else {
                        this.started = true
                        ": "
                    }
                this.fmt.append("$prefix$name")
            })
        }
        return this
    }

    public open fun finish(): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = this.result.andThen({ this.fmt.append(")") })

    public companion object {
        public operator fun invoke(
            fmt: StringBuilder,
            result: Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>,
            started: Boolean,
        ): DebugFlags = DebugFlags(
            fmt = fmt,
            resultCtorArg = result,
            started = started,
        )
    }
}
