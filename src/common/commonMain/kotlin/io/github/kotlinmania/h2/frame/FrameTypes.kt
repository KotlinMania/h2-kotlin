package io.github.kotlinmania.h2.frame

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.h2.frame.data.Data
import io.github.kotlinmania.h2.frame.goaway.GoAway
import io.github.kotlinmania.h2.frame.headers.Headers
import io.github.kotlinmania.h2.frame.headers.PushPromise
import io.github.kotlinmania.h2.frame.headers.fromFrameT
import io.github.kotlinmania.h2.frame.ping.Ping
import io.github.kotlinmania.h2.frame.priority.Priority
import io.github.kotlinmania.h2.frame.reset.Reset
import io.github.kotlinmania.h2.frame.settings.Settings
import io.github.kotlinmania.h2.frame.windowupdate.WindowUpdate
import io.github.kotlinmania.h2.hpack.decoder.DecoderError
import io.github.kotlinmania.rustlang.core.result.Result

public typealias FrameSize = UInt

public sealed class Frame<T> {
    public data class Data<T>(
        public var value: io.github.kotlinmania.h2.frame.data.Data<T>,
    ) : Frame<T>()
    public data class Headers<T>(
        public var value: io.github.kotlinmania.h2.frame.headers.Headers,
    ) : Frame<T>()
    public data class Priority<T>(
        public var value: io.github.kotlinmania.h2.frame.priority.Priority,
    ) : Frame<T>()
    public data class PushPromise<T>(
        public var value: io.github.kotlinmania.h2.frame.headers.PushPromise,
    ) : Frame<T>()
    public data class Settings<T>(
        public var value: io.github.kotlinmania.h2.frame.settings.Settings,
    ) : Frame<T>()
    public data class Ping<T>(
        public var value: io.github.kotlinmania.h2.frame.ping.Ping,
    ) : Frame<T>()
    public data class GoAway<T>(
        public var value: io.github.kotlinmania.h2.frame.goaway.GoAway,
    ) : Frame<T>()
    public data class WindowUpdate<T>(
        public var value: io.github.kotlinmania.h2.frame.windowupdate.WindowUpdate,
    ) : Frame<T>()
    public data class Reset<T>(
        public var value: io.github.kotlinmania.h2.frame.reset.Reset,
    ) : Frame<T>()

    public fun rustEquals(other: Frame<T>): Boolean = this == other

    public open fun <U> map(f: (T) -> U): Frame<U> =
        when (this) {
            is io.github.kotlinmania.h2.frame.data.Data<Bytes> -> {
                val (frame) = this as io.github.kotlinmania.h2.frame.data.Data<Bytes>
                frame.map(f).into()
            }
            is io.github.kotlinmania.h2.frame.headers.Headers -> {
                val (frame1) = this
                Frame.from(frame1)
            }
            is io.github.kotlinmania.h2.frame.priority.Priority -> {
                val (frame2) = this
                Frame.from(frame2)
            }
            is io.github.kotlinmania.h2.frame.headers.PushPromise -> {
                val (frame3) = this
                fromFrameT(frame3)
            }
            is io.github.kotlinmania.h2.frame.settings.Settings -> {
                val (frame4) = this
                Frame.from(frame4)
            }
            is io.github.kotlinmania.h2.frame.ping.Ping -> {
                val (frame5) = this
                Frame.from(frame5)
            }
            is io.github.kotlinmania.h2.frame.goaway.GoAway -> {
                val (frame6) = this
                Frame.from(frame6)
            }
            is io.github.kotlinmania.h2.frame.windowupdate.WindowUpdate -> {
                val (frame7) = this
                Frame.from(frame7)
            }
            is io.github.kotlinmania.h2.frame.reset.Reset -> {
                val (frame8) = this
                Frame.from(frame8)
            }
        }

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        when (this) {
            is io.github.kotlinmania.h2.frame.data.Data<Bytes> -> {
                val (frame) = this as io.github.kotlinmania.h2.frame.data.Data<Bytes>
                run {
                    fmt.append((frame).toString())
                    Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                }
            }
            is io.github.kotlinmania.h2.frame.headers.Headers -> {
                val (frame1) = this
                run {
                    fmt.append((frame1).toString())
                    Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                }
            }
            is io.github.kotlinmania.h2.frame.priority.Priority -> {
                val (frame2) = this
                run {
                    fmt.append((frame2).toString())
                    Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                }
            }
            is io.github.kotlinmania.h2.frame.headers.PushPromise -> {
                val (frame3) = this
                run {
                    fmt.append((frame3).toString())
                    Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                }
            }
            is io.github.kotlinmania.h2.frame.settings.Settings -> {
                val (frame4) = this
                run {
                    fmt.append((frame4).toString())
                    Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                }
            }
            is io.github.kotlinmania.h2.frame.ping.Ping -> {
                val (frame5) = this
                run {
                    fmt.append((frame5).toString())
                    Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                }
            }
            is io.github.kotlinmania.h2.frame.goaway.GoAway -> {
                val (frame6) = this
                run {
                    fmt.append((frame6).toString())
                    Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                }
            }
            is io.github.kotlinmania.h2.frame.windowupdate.WindowUpdate -> {
                val (frame7) = this
                run {
                    fmt.append((frame7).toString())
                    Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                }
            }
            is io.github.kotlinmania.h2.frame.reset.Reset -> {
                val (frame8) = this
                run {
                    fmt.append((frame8).toString())
                    Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
                }
            }
        }
}

/**
 * Errors that can occur during parsing an HTTP/2 frame.
 */
public sealed class Error {
    /**
     * A length value other than 8 was set on a PING message.
     */
    public data object BadFrameSize : Error()

    /**
     * The padding length was larger than the frame-header-specified
     * length of the payload.
     */
    public data object TooMuchPadding : Error()

    /**
     * An invalid setting value was provided
     */
    public data object InvalidSettingValue : Error()

    /**
     * An invalid window update value
     */
    public data object InvalidWindowUpdateValue : Error()

    /**
     * The payload length specified by the frame header was not the
     * value necessary for the specific frame type.
     */
    public data object InvalidPayloadLength : Error()

    /**
     * Received a payload with an ACK settings frame
     */
    public data object InvalidPayloadAckSettings : Error()

    /**
     * An invalid stream identifier was provided.
     *
     * This is returned if a SETTINGS, PING or GOAWAY frame is received with a
     * stream identifier other than zero.
     */
    public data object InvalidStreamId : Error()

    /**
     * A request or response is malformed.
     */
    public data object MalformedMessage : Error()

    /**
     * The decoded header list was too large to continue processing.
     */
    public data object HeaderListWayTooLarge : Error()

    /**
     * An invalid stream dependency ID was provided
     *
     * This is returned if a HEADERS or PRIORITY frame is received with an
     * invalid stream identifier.
     */
    public data object InvalidDependencyId : Error()

    /**
     * Failed to perform HPACK decoding
     */
    public data class Hpack(
        public var value: DecoderError,
    ) : Error()

    public fun rustEquals(other: Error): Boolean = this == other
}
