// port-lint: tests tests/go_away.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2.h2tests.tests.goaway

import io.github.kotlinmania.client.handshake
import io.github.kotlinmania.h2.Error
import io.github.kotlinmania.h2.h2support.src.frames.reason
import io.github.kotlinmania.h2.h2support.src.frames.status
import io.github.kotlinmania.h2.h2tests.tests.clientrequest.SETTINGS
import io.github.kotlinmania.h2.h2tests.tests.clientrequest.SETTINGS_ACK
import io.github.kotlinmania.h2support.prelude.*
import io.github.kotlinmania.http.request.get
import io.github.kotlinmania.mockio.Builder
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.ReadBuf

public val REASON: UInt = 0x40u

public val LOCAL_GO_AWAY: List<UByte> =
    listOf(
        0u.toUByte(),
        0u.toUByte(),
        8u.toUByte(),
        7u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
    )

public val REQUEST: List<UByte> =
    listOf(
        0u.toUByte(),
        0u.toUByte(),
        0x10u.toUByte(),
        1u.toUByte(),
        5u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
        0u.toUByte(),
        1u.toUByte(),
        0x82u.toUByte(),
        0x87u.toUByte(),
        0x41u.toUByte(),
        0x8Bu.toUByte(),
        0x9Du.toUByte(),
        0x29u.toUByte(),
        0xACu.toUByte(),
        0x4Bu.toUByte(),
        0x8Fu.toUByte(),
        0xA8u.toUByte(),
        0xE9u.toUByte(),
        0x19u.toUByte(),
        0x97u.toUByte(),
        0x21u.toUByte(),
        0xE9u.toUByte(),
        0x84u.toUByte(),
    )

internal fun goAway(lastStreamId: UInt, reason: UInt): Vec<UByte, Global> {
    val frame = Vec.from(listOf(0, 0, 15, 7, 0, 0, 0, 0, 0))
    frame.extendFromSlice(run { val rawBits = lastStreamId; ubyteArrayOf((rawBits shr 24).toUByte(), (rawBits shr 16).toUByte(), (rawBits shr 8).toUByte(), rawBits.toUByte()) })
    frame.extendFromSlice(run { val rawBits = reason; ubyteArrayOf((rawBits shr 24).toUByte(), (rawBits shr 16).toUByte(), (rawBits shr 8).toUByte(), rawBits.toUByte()) })
    frame.extendFromSlice("backoff".encodeToByteArray())
    return frame
}

internal fun assertRemoteGoAway(err: Error) {
    check(err.isGoAway()) { "expected GOAWAY, got $err" }
    check(err.isRemote())
    check(err.reason() == Reason.from(REASON))
    check(err.toString().contains("backoff"))
}

public open class FailingClose<T>(
    public var inner: T,
    public var bytesRead: Int,
    public var flushAt: Int?,
) {
    public companion object
}

public fun <T : AsyncRead> FailingClose<T>.pollRead(cx: Context, buf: ReadBuf): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
    val before = buf.filled().len()
    val result = Pin.new(this.inner).pollRead(cx, buf)
    this.bytesRead += buf.filled().len() - before
    return result
}

public fun <T : AsyncWrite> FailingClose<T>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.inner).pollWrite(cx, buf)

public fun <T : AsyncWrite> FailingClose<T>.pollFlush(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> =
    if ((this.flushAt?.let({ offset -> this.bytesRead >= offset }) ?: false)) {
        Poll.Ready(Result.Err(ErrorKind.BrokenPipe.into()))
    } else {
        Pin.new(this.inner).pollFlush(cx)
    }

public fun <T : AsyncWrite> FailingClose<T>.pollShutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Poll.Ready(Result.Err(ErrorKind.BrokenPipe.into()))

public class GoAwayTests {
    @kotlin.test.Test
    public fun receivedGoAwaySurvivesReadError() {
        val io =
            Builder
                .new()
                .handshake()
                .read(goAway(0u, REASON))
                .readError(ErrorKind.ConnectionReset.into())
                .build()
        var (client, conn) = handshake(io)
        assertRemoteGoAway(conn.unwrapErr())
        assertRemoteGoAway(pollFn({ cx -> client.pollReady(cx) }).unwrapErr())
    }

    @kotlin.test.Test
    public fun receivedGoAwaySurvivesWriteError() {
        val io =
            Builder
                .new()
                .handshake()
                .read(goAway(0u, REASON))
                .writeError(ErrorKind.BrokenPipe.into())
                .build()
        val (client, conn) = handshake(io)
        assertRemoteGoAway(conn.unwrapErr())
    }

    @kotlin.test.Test
    public fun receivedGoAwaySurvivesFlushError() {
        val io =
            Builder
                .new()
                .handshake()
                .read(goAway(0u, REASON))
                .write(SETTINGS_ACK)
                .build()
        val io1 = FailingClose(inner = io, bytesRead = 0, flushAt = 2 * SETTINGS.len() + goAway(0u, REASON).len())
        val (client, conn) = handshake(io1)
        assertRemoteGoAway(conn.unwrapErr())
    }

    @kotlin.test.Test
    public fun receivedGoAwaySurvivesShutdownError() {
        val io =
            Builder
                .new()
                .handshake()
                .read(goAway(0u, REASON))
                .write(SETTINGS_ACK)
                .write(LOCAL_GO_AWAY)
                .build()
        val io1 = FailingClose(inner = io, bytesRead = 0, flushAt = null)
        val (client, conn) = handshake(io1)
        assertRemoteGoAway(conn.unwrapErr())
    }

    @kotlin.test.Test
    public fun ioErrorWithoutReceivedGoAwayIsPreserved() {
        val io =
            Builder
                .new()
                .handshake()
                .readError(ErrorKind.ConnectionReset.into())
                .build()
        val (client, conn) = handshake(io)
        val err = conn.unwrapErr()
        check(err.getIo().unwrap().kind() == ErrorKind.ConnectionReset)
    }

    @kotlin.test.Test
    public fun noErrorGoAwayDoesNotHideIoError() {
        val io =
            Builder
                .new()
                .handshake()
                .read(goAway(0u, 0u))
                .readError(ErrorKind.ConnectionReset.into())
                .build()
        val (client, conn) = handshake(io)
        val err = conn.unwrapErr()
        check(err.getIo().unwrap().kind() == ErrorKind.ConnectionReset)
    }

    @kotlin.test.Test
    public fun receivedGoAwayDoesNotHideIoErrorOnActiveStream() {
        val io =
            Builder
                .new()
                .handshake()
                .write(REQUEST)
                .write(SETTINGS_ACK)
                .read(goAway(1u, REASON))
                .readError(ErrorKind.ConnectionReset.into())
                .build()
        var (client, conn) = handshake(io)
        val request = Request.get("https://http2.akamai.com/").body(Unit).unwrap()
        val (response, stream) = client.sendRequest(request, true).unwrap()
        val err = conn.unwrapErr()
        check(err.getIo().unwrap().kind() == ErrorKind.ConnectionReset)
        val err1 = response.unwrapErr()
        check(err1.getIo().unwrap().kind() == ErrorKind.ConnectionReset)
    }

    @kotlin.test.Test
    public fun receivedGoAwaySurvivesIoErrorAfterRejectingStream() {
        val io =
            Builder
                .new()
                .handshake()
                .write(REQUEST)
                .write(SETTINGS_ACK)
                .read(goAway(0u, REASON))
                .readError(ErrorKind.ConnectionReset.into())
                .build()
        var (client, conn) = handshake(io)
        val request = Request.get("https://http2.akamai.com/").body(Unit).unwrap()
        val (response, stream) = client.sendRequest(request, true).unwrap()
        assertRemoteGoAway(conn.unwrapErr())
        assertRemoteGoAway(response.unwrapErr())
    }

    @kotlin.test.Test
    public fun receivedGoAwaySurvivesIoErrorAfterCompletingStream() {
        val io =
            Builder
                .new()
                .handshake()
                .write(REQUEST)
                .write(SETTINGS_ACK)
                .read(listOf(0, 0, 1, 1, 5, 0, 0, 0, 1, 0x88))
                .read(goAway(1u, REASON))
                .readError(ErrorKind.ConnectionReset.into())
                .build()
        var (client, conn) = handshake(io)
        val request = Request.get("https://http2.akamai.com/").body(Unit).unwrap()
        val (response, stream) = client.sendRequest(request, true).unwrap()
        assertRemoteGoAway(conn.unwrapErr())
        val response1 = response.unwrap()
        check(response1.status() == StatusCode.OK)
        check(response1.body().isEndStream())
    }
}
