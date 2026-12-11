// port-lint: source frame/settings.rs
package io.github.kotlinmania.h2.frame.settings

import io.github.kotlinmania.bytes.buf.bufmut.BufMut
import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.frame.Error
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.FrameSize
import io.github.kotlinmania.h2.frame.head.Head
import io.github.kotlinmania.h2.frame.head.Kind
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.h2.frame.util.debugFlags
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.chunks
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.trace

public open class Settings(
    public var flags: SettingsFlags,
    // Fields
    internal var headerTableSize: UInt?,
    @set:kotlin.jvm.JvmName("assignEnablePushField") public var enablePush: UInt?,
    internal var maxConcurrentStreams: UInt?,
    internal var initialWindowSize: UInt?,
    internal var maxFrameSize: UInt?,
    internal var maxHeaderListSize: UInt?,
    @set:kotlin.jvm.JvmName("assignEnableConnectProtocolField") public var enableConnectProtocol: UInt?,
) {
    public open fun clone(): Settings = Settings(flags, headerTableSize, enablePush, maxConcurrentStreams, initialWindowSize, maxFrameSize, maxHeaderListSize, enableConnectProtocol)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Settings) return false
        if (this.flags != other.flags) return false
        if (this.headerTableSize != other.headerTableSize) return false
        if (this.enablePush != other.enablePush) return false
        if (this.maxConcurrentStreams != other.maxConcurrentStreams) return false
        if (this.initialWindowSize != other.initialWindowSize) return false
        if (this.maxFrameSize != other.maxFrameSize) return false
        if (this.maxHeaderListSize != other.maxHeaderListSize) return false
        if (this.enableConnectProtocol != other.enableConnectProtocol) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.flags.hashCode()
        result = 31 * result + (this.headerTableSize?.hashCode() ?: 0)
        result = 31 * result + (this.enablePush?.hashCode() ?: 0)
        result = 31 * result + (this.maxConcurrentStreams?.hashCode() ?: 0)
        result = 31 * result + (this.initialWindowSize?.hashCode() ?: 0)
        result = 31 * result + (this.maxFrameSize?.hashCode() ?: 0)
        result = 31 * result + (this.maxHeaderListSize?.hashCode() ?: 0)
        result = 31 * result + (this.enableConnectProtocol?.hashCode() ?: 0)
        return result
    }

    // ===== impl Settings =====
    public open fun isAck(): Boolean = this.flags.isAck()

    public open fun initialWindowSize(): UInt? = this.initialWindowSize

    public open fun setInitialWindowSize(size: UInt?) {
        this.initialWindowSize = size
    }

    public open fun maxConcurrentStreams(): UInt? = this.maxConcurrentStreams

    public open fun setMaxConcurrentStreams(max: UInt?) {
        this.maxConcurrentStreams = max
    }

    public open fun maxFrameSize(): UInt? = this.maxFrameSize

    public open fun setMaxFrameSize(size: UInt?) {
        if (size != null) {
            val value = size
            check(DEFAULT_MAX_FRAME_SIZE <= value && value <= MAX_MAX_FRAME_SIZE)
        }
        this.maxFrameSize = size
    }

    public open fun maxHeaderListSize(): UInt? = this.maxHeaderListSize

    public open fun setMaxHeaderListSize(size: UInt?) {
        this.maxHeaderListSize = size
    }

    public open fun isPushEnabled(): Boolean? = this.enablePush?.let({ value -> value != 0u })

    public open fun setEnablePush(enable: Boolean) {
        this.enablePush = (if (enable) 1u else 0u)
    }

    public open fun isExtendedConnectProtocolEnabled(): Boolean? = this.enableConnectProtocol?.let({ value -> value != 0u })

    public open fun setEnableConnectProtocol(value: UInt?) {
        this.enableConnectProtocol = value
    }

    public open fun headerTableSize(): UInt? = this.headerTableSize

    public open fun setHeaderTableSize(size: UInt?) {
        this.headerTableSize = size
    }

    public open fun payloadLen(): Int {
        var len = 0
        this.forEach({ len += 6 })
        return len
    }

    public open fun encode(dst: BytesMut) {
        // Create & encode an appropriate frame head
        val head = Head.new(Kind.Settings, UByte.from(this.flags), StreamId.zero())
        val payloadLen = this.payloadLen()
        trace("encoding SETTINGS; len={}", payloadLen)
        head.encode(payloadLen, dst)
        // Encode the settings
        this.forEach({ setting ->
            trace("encoding setting; val={:?}", setting)
            setting.encode(dst)
        })
    }

    public open fun forEach(f: (Setting) -> Unit) {
        when (val matchVal = this.headerTableSize) {
            null -> {}
            else -> {
                val v = matchVal
                f(Setting.HeaderTableSize(v))
            }
        }
        when (val matchVal1 = this.enablePush) {
            null -> {}
            else -> {
                val v1 = matchVal1
                f(Setting.EnablePush(v1))
            }
        }
        when (val matchVal2 = this.maxConcurrentStreams) {
            null -> {}
            else -> {
                val v2 = matchVal2
                f(Setting.MaxConcurrentStreams(v2))
            }
        }
        when (val matchVal3 = this.initialWindowSize) {
            null -> {}
            else -> {
                val v3 = matchVal3
                f(Setting.InitialWindowSize(v3))
            }
        }
        when (val matchVal4 = this.maxFrameSize) {
            null -> {}
            else -> {
                val v4 = matchVal4
                f(Setting.MaxFrameSize(v4))
            }
        }
        when (val matchVal5 = this.maxHeaderListSize) {
            null -> {}
            else -> {
                val v5 = matchVal5
                f(Setting.MaxHeaderListSize(v5))
            }
        }
        when (val matchVal6 = this.enableConnectProtocol) {
            null -> {}
            else -> {
                val v6 = matchVal6
                f(Setting.EnableConnectProtocol(v6))
            }
        }
    }

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        val builder = debugStructNew(f, "Settings")
        builder.field("flags", this.flags)
        this.forEach({ setting -> when (setting) {
            is Setting.EnablePush -> {
                val (v) = setting
                builder.field("enable_push", v)
            }
            is Setting.HeaderTableSize -> {
                val (v1) = setting
                builder.field("header_table_size", v1)
            }
            is Setting.InitialWindowSize -> {
                val (v2) = setting
                builder.field("initial_window_size", v2)
            }
            is Setting.MaxConcurrentStreams -> {
                val (v3) = setting
                builder.field("max_concurrent_streams", v3)
            }
            is Setting.MaxFrameSize -> {
                val (v4) = setting
                builder.field("max_frame_size", v4)
            }
            is Setting.MaxHeaderListSize -> {
                val (v5) = setting
                builder.field("max_header_list_size", v5)
            }
            is Setting.EnableConnectProtocol -> {
                val (v6) = setting
                builder.field("enable_connect_protocol", v6)
            }
        } })
        return run {
            builder.finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }
    }

    public companion object {
        public fun default(): Settings = Settings(SettingsFlags.default(), null, null, null, null, null, null, null)

        public fun ack(): Settings = Settings.default().let { structBase0 -> Settings(flags = SettingsFlags.ack(), headerTableSize = structBase0.headerTableSize, enablePush = structBase0.enablePush, maxConcurrentStreams = structBase0.maxConcurrentStreams, initialWindowSize = structBase0.initialWindowSize, maxFrameSize = structBase0.maxFrameSize, maxHeaderListSize = structBase0.maxHeaderListSize, enableConnectProtocol = structBase0.enableConnectProtocol) }

        public fun load(head: Head, payload: List<UByte>): Result<Settings, Error> {
            check(head.kind() == Kind.Settings)
            if (!head.streamId().isZero()) {
                return Result.Err<Settings, Error>(Error.InvalidStreamId)
            }
            // Load the flag
            val flag = SettingsFlags.load(head.flag())
            if (flag.isAck()) {
                // Ensure that the payload is empty
                if (!payload.isEmpty()) {
                    return Result.Err<Settings, Error>(Error.InvalidPayloadLength)
                }
                // Return the ACK frame
                return Result.Ok<Settings, Error>(Settings.ack())
            }
            // Ensure the payload length is correct, each setting is 6 bytes long.
            if (payload.size % 6 != 0) {
                debug("invalid settings payload length; len={:?}", payload.size)
                return Result.Err<Settings, Error>(Error.InvalidPayloadAckSettings)
            }
            val settings = Settings.default()
            check(!settings.flags.isAck())
            for (raw in payload.chunks(6)) {
                when (val matchVal = Setting.load(raw)) {
                    is Setting.HeaderTableSize -> {
                        val (value) = matchVal
                        settings.headerTableSize = value
                    }
                    is Setting.EnablePush -> {
                        val (value1) = matchVal
                        when (value1) {
                            0u, 1u -> {
                                settings.enablePush = value1
                            }
                            else -> {
                                return Result.Err<Settings, Error>(Error.InvalidSettingValue)
                            }
                        }
                    }
                    is Setting.MaxConcurrentStreams -> {
                        val (value2) = matchVal
                        settings.maxConcurrentStreams = value2
                    }
                    is Setting.InitialWindowSize -> {
                        val (value3) = matchVal
                        if (value3.toInt() > MAX_INITIAL_WINDOW_SIZE) {
                            return Result.Err<Settings, Error>(Error.InvalidSettingValue)
                        } else {
                            settings.initialWindowSize = value3
                        }
                    }
                    is Setting.MaxFrameSize -> {
                        val (value4) = matchVal
                        if (DEFAULT_MAX_FRAME_SIZE <= value4 && value4 <= MAX_MAX_FRAME_SIZE) {
                            settings.maxFrameSize = value4
                        } else {
                            return Result.Err<Settings, Error>(Error.InvalidSettingValue)
                        }
                    }
                    is Setting.MaxHeaderListSize -> {
                        val (value5) = matchVal
                        settings.maxHeaderListSize = value5
                    }
                    is Setting.EnableConnectProtocol -> {
                        val (value6) = matchVal
                        when (value6) {
                            0u, 1u -> {
                                settings.enableConnectProtocol = value6
                            }
                            else -> {
                                return Result.Err<Settings, Error>(Error.InvalidSettingValue)
                            }
                        }
                    }
                    null -> {}
                }
            }
            return Result.Ok<Settings, Error>(settings)
        }
    }
}

/**
 * An enum that lists all valid settings that can be sent in a SETTINGS
 * frame.
 *
 * Each setting has a value that is a 32 bit unsigned integer (6.5.1.).
 */
public sealed class Setting {
    public data class HeaderTableSize(
        public var value: UInt,
    ) : Setting()
    public data class EnablePush(
        public var value: UInt,
    ) : Setting()
    public data class MaxConcurrentStreams(
        public var value: UInt,
    ) : Setting()
    public data class InitialWindowSize(
        public var value: UInt,
    ) : Setting()
    public data class MaxFrameSize(
        public var value: UInt,
    ) : Setting()
    public data class MaxHeaderListSize(
        public var value: UInt,
    ) : Setting()
    public data class EnableConnectProtocol(
        public var value: UInt,
    ) : Setting()

    // ===== impl Setting =====
    public open fun encode(dst: BytesMut) {
        val (kind, value) =
            when (this) {
                is Setting.HeaderTableSize -> {
                    val (v) = this
                    Pair(1, v)
                }
                is Setting.EnablePush -> {
                    val (v1) = this
                    Pair(2, v1)
                }
                is Setting.MaxConcurrentStreams -> {
                    val (v2) = this
                    Pair(3, v2)
                }
                is Setting.InitialWindowSize -> {
                    val (v3) = this
                    Pair(4, v3)
                }
                is Setting.MaxFrameSize -> {
                    val (v4) = this
                    Pair(5, v4)
                }
                is Setting.MaxHeaderListSize -> {
                    val (v5) = this
                    Pair(6, v5)
                }
                is Setting.EnableConnectProtocol -> {
                    val (v6) = this
                    Pair(8, v6)
                }
            }
        dst.putU16(kind)
        dst.putU32(value)
    }

    public companion object {
        /**
         * Creates a new `Setting` with the correct variant corresponding to the
         * given setting id, based on the settings IDs defined in section
         * 6.5.2.
         */
        public fun fromId(id: UShort, value: UInt): Setting? =
            when (id) {
                1u.toUShort() -> Setting.HeaderTableSize(value)
                2u.toUShort() -> Setting.EnablePush(value)
                3u.toUShort() -> Setting.MaxConcurrentStreams(value)
                4u.toUShort() -> Setting.InitialWindowSize(value)
                5u.toUShort() -> Setting.MaxFrameSize(value)
                6u.toUShort() -> Setting.MaxHeaderListSize(value)
                8u.toUShort() -> Setting.EnableConnectProtocol(value)
                else -> null
            }

        /**
         * Creates a new `Setting` by parsing the given buffer of 6 bytes, which
         * contains the raw byte representation of the setting, according to the
         * "SETTINGS format" defined in section 6.5.1.
         *
         * The `raw` parameter should have length at least 6 bytes, since the
         * length of the raw setting is exactly 6 bytes.
         *
         * # Panics
         *
         * If given a buffer shorter than 6 bytes, the function will panic.
         */
        public fun load(raw: List<UByte>): Setting? {
            val id: UShort = ((raw[0].toUShort().toUInt() shl 8).toUShort()) or raw[1].toUShort()
            val value: UInt = ((raw[2 + 0].toUInt()) shl 24) or ((raw[2 + 1].toUInt()) shl 16) or ((raw[2 + 2].toUInt()) shl 8) or ((raw[2 + 3].toUInt()) shl 0)
            return Setting.fromId(id, value)
        }
    }
}

public open class SettingsFlags(
    public var value: UByte,
) {
    public var field0: UByte
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): SettingsFlags = SettingsFlags(value)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is SettingsFlags) return false
        if (this.value != other.value) return false
        return true
    }

    override fun hashCode(): Int = this.value.hashCode()

    // ===== impl SettingsFlags =====
    public open fun isAck(): Boolean = this.value and ACK == ACK

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = debugFlags(f, this.value).flagIf(this.isAck(), "ACK").finish()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<SettingsFlags> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "SettingsFlags",
                    fields = listOf(
                        FieldSpec("value", 1L, 1L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    SettingsFlags(
                        (PrimitiveLayouts.U8).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U8).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<SettingsFlags> = TYPE_LAYOUT

        public fun default(): SettingsFlags = SettingsFlags(0u)

        public fun empty(): SettingsFlags = SettingsFlags(0u.toUByte())

        public fun load(bits: UByte): SettingsFlags = SettingsFlags(bits and ALL)

        public fun ack(): SettingsFlags = SettingsFlags(ACK)
    }
}

public val ACK: UByte = 0x1u.toUByte()

public val ALL: UByte = ACK

/**
 * The default value of SETTINGS_HEADER_TABLE_SIZE
 */
public val DEFAULT_SETTINGS_HEADER_TABLE_SIZE: Int = 4096

/**
 * The default value of SETTINGS_INITIAL_WINDOW_SIZE
 */
public val DEFAULT_INITIAL_WINDOW_SIZE: UInt = 65535u

/**
 * The default value of MAX_FRAME_SIZE
 */
public val DEFAULT_MAX_FRAME_SIZE: FrameSize = 16384u

/**
 * INITIAL_WINDOW_SIZE upper bound
 */
public val MAX_INITIAL_WINDOW_SIZE: Int = (1 shl 31) - 1

/**
 * MAX_FRAME_SIZE upper bound
 */
public val MAX_MAX_FRAME_SIZE: FrameSize = (1u shl 24) - 1u

public fun <T> fromFrameT(src: Settings): Frame<T> = Frame.Settings(src)

public fun UByte.Companion.from(src: SettingsFlags): UByte = src.value
