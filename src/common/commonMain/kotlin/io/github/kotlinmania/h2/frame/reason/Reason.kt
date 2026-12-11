// port-lint: source frame/reason.rs
package io.github.kotlinmania.h2.frame.reason

import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugTupleNew
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.result.Result

/**
 * HTTP/2 error codes.
 *
 * Error codes are used in `RST_STREAM` and `GOAWAY` frames to convey the
 * reasons for the stream or connection error. For example,
 * [SendStream.sendReset] takes a `Reason` argument. Also, the `Error` type
 * may contain a `Reason`.
 *
 * Error codes share a common code space. Some error codes apply only to
 * streams, others apply only to connections, and others may apply to either.
 * See [RFC 7540] for more information.
 *
 * See [Error Codes in the spec][spec].
 *
 * [spec]: http://httpwg.org/specs/rfc7540.html#ErrorCodes
 * [SendStream.sendReset]: struct.SendStream.html#method.sendReset
 */
public open class Reason(
    public var value: UInt,
) {
    public var field0: UInt
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): Reason = Reason(value)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Reason) return false
        if (this.value != other.value) return false
        return true
    }

    override fun hashCode(): Int = this.value.hashCode()

    /**
     * Get a string description of the error code.
     */
    public open fun description(): String =
        when (this.value) {
            0u -> "not a result of an error"
            1u -> "unspecific protocol error detected"
            2u -> "unexpected internal error encountered"
            3u -> "flow-control protocol violated"
            4u -> "settings ACK not received in timely manner"
            5u -> "received frame when stream half-closed"
            6u -> "frame with invalid size"
            7u -> "refused stream before processing any application logic"
            8u -> "stream no longer needed"
            9u -> "unable to maintain the header compression context"
            10u -> {
                "connection established in response to a CONNECT request was reset or abnormally closed"
            }
            11u -> "detected excessive load generating behavior"
            12u -> "security properties do not meet minimum requirements"
            13u -> "endpoint requires HTTP/1.1"
            else -> "unknown reason"
        }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> {
        val name =
            when (val matchVal = this.value) {
                0u -> "NO_ERROR"
                1u -> "PROTOCOL_ERROR"
                2u -> "INTERNAL_ERROR"
                3u -> "FLOW_CONTROL_ERROR"
                4u -> "SETTINGS_TIMEOUT"
                5u -> "STREAM_CLOSED"
                6u -> "FRAME_SIZE_ERROR"
                7u -> "REFUSED_STREAM"
                8u -> "CANCEL"
                9u -> "COMPRESSION_ERROR"
                10u -> "CONNECT_ERROR"
                11u -> "ENHANCE_YOUR_CALM"
                12u -> "INADEQUATE_SECURITY"
                13u -> "HTTP_1_1_REQUIRED"
                else -> {
                    val other = matchVal
                    return run {
                        debugTupleNew(f, "Reason").field(Hex(other)).finish()
                        Result.Ok<Unit, Error>(Unit)
                    }
                }
            }
        return run {
            f.append(name)
            Result.Ok<Unit, Error>(Unit)
        }
    }

    public open fun fmtDisplay(fmt: StringBuilder): Result<Unit, Error> =
        run {
            fmt.append("${this.description()}")
            Result.Ok<Unit, Error>(Unit)
        }

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<Reason> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "Reason",
                    fields = listOf(
                        FieldSpec("value", 4L, 4L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    Reason(
                        (PrimitiveLayouts.U32).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U32).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<Reason> = TYPE_LAYOUT

        /**
         * The associated condition is not a result of an error.
         *
         * For example, a GOAWAY might include this code to indicate graceful
         * shutdown of a connection.
         */
        public val NO_ERROR: Reason
            get() = Reason(0u)

        /**
         * The endpoint detected an unspecific protocol error.
         *
         * This error is for use when a more specific error code is not available.
         */
        public val PROTOCOL_ERROR: Reason
            get() = Reason(1u)

        /**
         * The endpoint encountered an unexpected internal error.
         */
        public val INTERNAL_ERROR: Reason
            get() = Reason(2u)

        /**
         * The endpoint detected that its peer violated the flow-control protocol.
         */
        public val FLOW_CONTROL_ERROR: Reason
            get() = Reason(3u)

        /**
         * The endpoint sent a SETTINGS frame but did not receive a response in
         * a timely manner.
         */
        public val SETTINGS_TIMEOUT: Reason
            get() = Reason(4u)

        /**
         * The endpoint received a frame after a stream was half-closed.
         */
        public val STREAM_CLOSED: Reason
            get() = Reason(5u)

        /**
         * The endpoint received a frame with an invalid size.
         */
        public val FRAME_SIZE_ERROR: Reason
            get() = Reason(6u)

        /**
         * The endpoint refused the stream prior to performing any application
         * processing.
         */
        public val REFUSED_STREAM: Reason
            get() = Reason(7u)

        /**
         * Used by the endpoint to indicate that the stream is no longer needed.
         */
        public val CANCEL: Reason
            get() = Reason(8u)

        /**
         * The endpoint is unable to maintain the header compression context for
         * the connection.
         */
        public val COMPRESSION_ERROR: Reason
            get() = Reason(9u)

        /**
         * The connection established in response to a CONNECT request was reset
         * or abnormally closed.
         */
        public val CONNECT_ERROR: Reason
            get() = Reason(10u)

        /**
         * The endpoint detected that its peer is exhibiting a behavior that might
         * be generating excessive load.
         */
        public val ENHANCE_YOUR_CALM: Reason
            get() = Reason(11u)

        /**
         * The underlying transport has properties that do not meet minimum
         * security requirements.
         */
        public val INADEQUATE_SECURITY: Reason
            get() = Reason(12u)

        /**
         * The endpoint requires that HTTP/1.1 be used instead of HTTP/2.
         */
        public val HTTP_1_1_REQUIRED: Reason
            get() = Reason(13u)

        public fun from(src: UInt): Reason = Reason(src)
    }
}

public fun UInt.Companion.from(src: Reason): UInt = src.value

public open class Hex(
    public var value: UInt,
) {
    public var field0: UInt
        get() = value
        set(v) {
            value = v
        }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
            f.append((this.value).toString())
            Result.Ok<Unit, Error>(Unit)
        }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<Hex> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "Hex",
                    fields = listOf(
                        FieldSpec("value", 4L, 4L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    Hex(
                        (PrimitiveLayouts.U32).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U32).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<Hex> = TYPE_LAYOUT
    }
}
