// port-lint: tests frames.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2support.h2support.src.frames

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.h2support.frame.Frame
import io.github.kotlinmania.h2support.frame.StreamId
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.http.status.StatusCode
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.copyFromSlice

public val SETTINGS: List<UByte> = listOf(0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 4u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte())

public val SETTINGS_ACK: List<UByte> = listOf(0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 4u.toUByte(), 1u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte())

// ==== helper functions to easily construct h2 Frames ====
public fun headers(id: StreamId): Mock<frame.Headers> = Mock(frame.Headers.new(id, frame.Pseudo.default(), HeaderMap.default()))

public fun data(id: StreamId, buf: List<UByte>): Mock<frame.Data> {
    val buf1 = Bytes.copyFromSlice(buf)
    return Mock(frame.Data.new(id, buf1))
}

public fun pushPromise(id: StreamId, promised: StreamId): Mock<frame.PushPromise> = Mock(frame.PushPromise.new(id, promised, frame.Pseudo.default(), HeaderMap.default()))

public fun windowUpdate(id: StreamId, sz: UInt): frame.WindowUpdate = frame.WindowUpdate.new(id, sz.toInt())

public fun goAway(id: StreamId): Mock<frame.GoAway> = Mock(frame.GoAway.new(id, frame.Reason.NO_ERROR))

public fun reset(id: StreamId): Mock<frame.Reset> = Mock(frame.Reset.new(id, frame.Reason.NO_ERROR))

public fun settings(): Mock<frame.Settings> = Mock(frame.Settings.default())

public fun settingsAck(): Mock<frame.Settings> = Mock(frame.Settings.ack())

public fun ping(payload: UByteArray): Mock<frame.Ping> = Mock(frame.Ping.new(payload))

// === Generic helpers of all frame types
public open class Mock<T>(
    public var value: T,
) {
    public var field0: T
        get() = value
        set(v) {
            value = v
        }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
            f.append((this.value).toString())
            Result.Ok<Unit, Error>(Unit)
        }

    public companion object
}

public fun fromFrame(src: Mock<Frame>): Frame = src.value

// Headers helpers
public fun <M, U> Mock<frame.Headers>.request(method: M, uri: U): Mock<frame.Headers> {
    val method1 = method.tryInto().unwrap()
    val uri1 = uri.tryInto().unwrap()
    val (id, _, fields) = this.intoParts()
    val extensions: Mock<frame.Headers> = Mock.default()
    val pseudo = frame.Pseudo.request(method1, uri1, extensions)
    val frame = frame.Headers.new(id, pseudo, fields)
    return Mock(frame)
}

public fun <M> Mock<frame.Headers>.method(method: M): Mock<frame.Headers> {
    val method1 = method.tryInto().unwrap()
    val (id, pseudo, fields) = this.intoParts()
    val frame = frame.Headers.new(id, pseudo.copy(method = method1), fields)
    return Mock(frame)
}

public fun Mock<frame.Headers>.pseudo(pseudo: frame.Pseudo): Mock<frame.Headers> {
    val (id, _, fields) = this.intoParts()
    val frame = frame.Headers.new(id, pseudo, fields)
    return Mock(frame)
}

public fun <S> Mock<frame.Headers>.response(status: S): Mock<frame.Headers> {
    val status1 = status.tryInto().unwrap()
    val (id, _, fields) = this.intoParts()
    val frame = frame.Headers.new(id, frame.Pseudo.response(status1), fields)
    return Mock(frame)
}

public fun Mock<frame.Headers>.fields(fields: HeaderMap): Mock<frame.Headers> {
    val (id, pseudo, _) = this.intoParts()
    val frame = frame.Headers.new(id, pseudo, fields)
    return Mock(frame)
}

public fun <K, V> Mock<frame.Headers>.field(key: K, value: V): Mock<frame.Headers> {
    var (id, pseudo, fields) = this.intoParts()
    fields.insert(key.tryInto().unwrap(), value.tryInto().unwrap())
    val frame = frame.Headers.new(id, pseudo, fields)
    return Mock(frame)
}

public fun Mock<frame.Headers>.status(value: StatusCode): Mock<frame.Headers> {
    var (id, pseudo, fields) = this.intoParts()
    pseudo.setStatus(value)
    return Mock(frame.Headers.new(id, pseudo, fields))
}

public fun Mock<frame.Headers>.scheme(value: String): Mock<frame.Headers> {
    var (id, pseudo, fields) = this.intoParts()
    val value1 = value.parse().unwrap()
    pseudo.setScheme(value1)
    return Mock(frame.Headers.new(id, pseudo, fields))
}

public fun Mock<frame.Headers>.eos(): Mock<frame.Headers> {
    this.value.setEndStream()
    return this
}

public fun Mock<frame.Headers>.intoFields(): HeaderMap = this.value.intoParts().second

public fun Mock<frame.Headers>.intoParts(): Triple<StreamId, frame.Pseudo, HeaderMap> {
    check(!this.value.isEndStream()) { "eos flag will be lost" }
    check(this.value.isEndHeaders()) { "unset eoh will be lost" }
    val id = this.value.streamId()
    val parts = this.value.intoParts()
    return Triple(id, parts.value, parts.field1)
}

public fun fromHeaders(src: Mock<frame.Headers>): frame.Headers = src.value

// Data helpers
public fun Mock<frame.Data>.padded(): Mock<frame.Data> {
    this.value.setPadded()
    return this
}

@kotlin.jvm.JvmName("MockEosOverload2") public fun Mock<frame.Data>.eos(): Mock<frame.Data> {
    this.value.setEndStream(true)
    return this
}

// PushPromise helpers
@kotlin.jvm.JvmName("MockRequestOverload2") public fun <M, U> Mock<frame.PushPromise>.request(method: M, uri: U): Mock<frame.PushPromise> {
    val method1 = method.tryInto().unwrap()
    val uri1 = uri.tryInto().unwrap()
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    val promised = tupleVal[1]
    val fields = tupleVal[3]
    val extensions: Mock<frame.PushPromise> = Mock.default()
    val pseudo = frame.Pseudo.request(method1, uri1, extensions)
    val frame = frame.PushPromise.new(id, promised, pseudo, fields)
    return Mock(frame)
}

@kotlin.jvm.JvmName("MockFieldsOverload2") public fun Mock<frame.PushPromise>.fields(fields: HeaderMap): Mock<frame.PushPromise> {
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    val promised = tupleVal[1]
    val pseudo = tupleVal[2]
    val frame = frame.PushPromise.new(id, promised, pseudo, fields)
    return Mock(frame)
}

@kotlin.jvm.JvmName("MockFieldOverload2") public fun <K, V> Mock<frame.PushPromise>.field(key: K, value: V): Mock<frame.PushPromise> {
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    val promised = tupleVal[1]
    val pseudo = tupleVal[2]
    var fields = tupleVal[3]
    fields.insert(key.tryInto().unwrap(), value.tryInto().unwrap())
    val frame = frame.PushPromise.new(id, promised, pseudo, fields)
    return Mock(frame)
}

@kotlin.jvm.JvmName("MockIntoPartsOverload2") public fun Mock<frame.PushPromise>.intoParts(): List<Any?> {
    check(this.value.isEndHeaders()) { "unset eoh will be lost" }
    val id = this.value.streamId()
    val promised = this.value.promisedId()
    val parts = this.value.intoParts()
    return listOf(id, promised, parts.value, parts.field1)
}

// GoAway helpers
public fun Mock<frame.GoAway>.protocolError(): Mock<frame.GoAway> = this.reason(frame.Reason.PROTOCOL_ERROR)

public fun Mock<frame.GoAway>.internalError(): Mock<frame.GoAway> = this.reason(frame.Reason.INTERNAL_ERROR)

public fun Mock<frame.GoAway>.flowControl(): Mock<frame.GoAway> = this.reason(frame.Reason.FLOW_CONTROL_ERROR)

public fun Mock<frame.GoAway>.frameSize(): Mock<frame.GoAway> = this.reason(frame.Reason.FRAME_SIZE_ERROR)

public fun Mock<frame.GoAway>.calm(): Mock<frame.GoAway> = this.reason(frame.Reason.ENHANCE_YOUR_CALM)

public fun Mock<frame.GoAway>.noError(): Mock<frame.GoAway> = this.reason(frame.Reason.NO_ERROR)

public fun Mock<frame.GoAway>.data(debugData: Bytes): Mock<frame.GoAway> = Mock(frame.GoAway.withDebugData(this.value.lastStreamId(), this.value.reason(), debugData))

public fun Mock<frame.GoAway>.reason(reason: frame.Reason): Mock<frame.GoAway> = Mock(frame.GoAway.withDebugData(this.value.lastStreamId(), reason, this.value.debugData().clone()))

// ==== Reset helpers
@kotlin.jvm.JvmName("MockProtocolErrorOverload2") public fun Mock<frame.Reset>.protocolError(): Mock<frame.Reset> {
    val id = this.value.streamId()
    return Mock(frame.Reset.new(id, frame.Reason.PROTOCOL_ERROR))
}

@kotlin.jvm.JvmName("MockFlowControlOverload2") public fun Mock<frame.Reset>.flowControl(): Mock<frame.Reset> {
    val id = this.value.streamId()
    return Mock(frame.Reset.new(id, frame.Reason.FLOW_CONTROL_ERROR))
}

public fun Mock<frame.Reset>.refused(): Mock<frame.Reset> {
    val id = this.value.streamId()
    return Mock(frame.Reset.new(id, frame.Reason.REFUSED_STREAM))
}

public fun Mock<frame.Reset>.cancel(): Mock<frame.Reset> {
    val id = this.value.streamId()
    return Mock(frame.Reset.new(id, frame.Reason.CANCEL))
}

public fun Mock<frame.Reset>.streamClosed(): Mock<frame.Reset> {
    val id = this.value.streamId()
    return Mock(frame.Reset.new(id, frame.Reason.STREAM_CLOSED))
}

@kotlin.jvm.JvmName("MockInternalErrorOverload2") public fun Mock<frame.Reset>.internalError(): Mock<frame.Reset> {
    val id = this.value.streamId()
    return Mock(frame.Reset.new(id, frame.Reason.INTERNAL_ERROR))
}

@kotlin.jvm.JvmName("MockReasonOverload2") public fun Mock<frame.Reset>.reason(reason: frame.Reason): Mock<frame.Reset> {
    val id = this.value.streamId()
    return Mock(frame.Reset.new(id, reason.toInt()))
}

// ==== Settings helpers
public fun Mock<frame.Settings>.maxConcurrentStreams(max: UInt): Mock<frame.Settings> {
    this.value.setMaxConcurrentStreams(max)
    return this
}

public fun Mock<frame.Settings>.maxFrameSize(value: UInt): Mock<frame.Settings> {
    this.value.setMaxFrameSize(value)
    return this
}

public fun Mock<frame.Settings>.initialWindowSize(value: UInt): Mock<frame.Settings> {
    this.value.setInitialWindowSize(value)
    return this
}

public fun Mock<frame.Settings>.maxHeaderListSize(value: UInt): Mock<frame.Settings> {
    this.value.setMaxHeaderListSize(value)
    return this
}

public fun Mock<frame.Settings>.disablePush(): Mock<frame.Settings> {
    this.value.setEnablePush(false)
    return this
}

public fun Mock<frame.Settings>.enableConnectProtocol(value: UInt): Mock<frame.Settings> {
    this.value.setEnableConnectProtocol(value)
    return this
}

public fun Mock<frame.Settings>.headerTableSize(value: UInt): Mock<frame.Settings> {
    this.value.setHeaderTableSize(value)
    return this
}

public fun fromSettings(src: Mock<frame.Settings>): frame.Settings = src.value

// ==== Ping helpers
public fun Mock<frame.Ping>.pong(): Mock<frame.Ping> {
    val payload = this.value.intoPayload()
    return Mock(frame.Ping.pong(payload))
}
