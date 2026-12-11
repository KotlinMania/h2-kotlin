// port-lint: tests tests/codec_write.rs
package io.github.kotlinmania.h2.h2tests.tests.codecwrite

import io.github.kotlinmania.client.handshake
import io.github.kotlinmania.futures.future.Join
import io.github.kotlinmania.h2.h2support.src.assert.assertDefaultSettings
import io.github.kotlinmania.h2.h2support.src.frames.Mock
import io.github.kotlinmania.h2.h2support.src.frames.eos
import io.github.kotlinmania.h2.h2support.src.frames.field
import io.github.kotlinmania.h2.h2support.src.frames.headers
import io.github.kotlinmania.h2.h2support.src.frames.request
import io.github.kotlinmania.h2.h2support.src.frames.response
import io.github.kotlinmania.h2.h2support.src.frames.status
import io.github.kotlinmania.h2.h2support.src.futureext.join
import io.github.kotlinmania.h2.h2support.src.prelude.MAGIC_PREFACE
import io.github.kotlinmania.h2.h2support.src.prelude.buildLargeHeaders
import io.github.kotlinmania.h2.h2support.src.prelude.handshakeReadSettings
import io.github.kotlinmania.h2.h2support.src.traceInit
import io.github.kotlinmania.h2.h2tests.tests.clientrequest.SETTINGS
import io.github.kotlinmania.h2.h2tests.tests.clientrequest.SETTINGS_ACK
import io.github.kotlinmania.h2support.prelude.*
import io.github.kotlinmania.http.request.builder
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.mockio.Builder
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.store
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.ReadBuf
import io.github.kotlinmania.tokio.sync.oneshot.channel

/**
 * An IO wrapper whose `pollWrite` returns `Ready(Ok(0))` once the flag is set.
 */
public open class ZeroWriteIo<T>(
    public var inner: T,
    public var zeroWrites: AtomicBool,
) {
    public companion object
}

public fun <T : AsyncRead> ZeroWriteIo<T>.pollRead(cx: Context, buf: ReadBuf): Poll<Result<Unit, Error>> = Pin.new(this.inner).pollRead(cx, buf)

public fun <T : AsyncWrite> ZeroWriteIo<T>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> {
    if (this.zeroWrites.load(Ordering.SeqCst)) {
        return Poll.Ready(Result.Ok(0))
    }
    return Pin.new(this.inner).pollWrite(cx, buf)
}

public fun <T : AsyncWrite> ZeroWriteIo<T>.pollFlush(cx: Context): Poll<Result<Unit, Error>> = Pin.new(this.inner).pollFlush(cx)

public fun <T : AsyncWrite> ZeroWriteIo<T>.pollShutdown(cx: Context): Poll<Result<Unit, Error>> = Pin.new(this.inner).pollShutdown(cx)

public class CodecWriteTests {
    @kotlin.test.Test
    public fun writeContinuationFrames() {
        // An invalid dependency ID results in a stream level error. The hpack
        // payload should still be decoded.
        traceInit()
        var (io, srv) = Mock.new()
        val large = buildLargeHeaders()
        // Build the large request frame
        val frame = large.fold(headers(1).request("GET", "https://http2.akamai.com/"), { frame, (name, value) -> frame.field(name, value) })
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(frame.eos())
                srv.sendFrame(headers(1).response(204).eos())
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                var request = Request.builder()
                request = request.uri("https://http2.akamai.com/")
                for ((name, value) in large) {
                    request = request.header(name, value)
                }
                val request1 = request.body(Unit).unwrap()
                val req =
                    run {
                        val res = client.sendRequest(request1, true).expect("send_request1").first
                        val response = res.unwrap()
                        check(response.status() == StatusCode.NO_CONTENT)
                    }
                conn.drive(req)
                conn.unwrap()
            }
        join(srv1, client1)
    }

    @kotlin.test.Test
    public fun clientSettingsHeaderTableSize() {
        // A server sets the SETTINGS_HEADER_TABLE_SIZE to 0, test that the
        // client doesn't send indexed headers.
        traceInit()
        val io =
            Builder
                .new()
                .handshakeReadSettings(listOf(0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 0x1, 0, 0, 0, 0))
                .write(listOf(0, 0, 0x10, 1, 5, 0, 0, 0, 1, 0x82, 0x87, 0x41, 0x8B, 0x9D, 0x29, 0xAC, 0x4B, 0x8F, 0xA8, 0xE9, 0x19, 0x97, 0x21, 0xE9, 0x84))
                .write(SETTINGS_ACK)
                .read(listOf(0, 0, 1, 1, 5, 0, 0, 0, 1, 137))
                .write(listOf(0, 0, 0x11, 1, 5, 0, 0, 0, 3, 0x20, 0x82, 0x87, 0x1, 0x8B, 0x9D, 0x29, 0xAC, 0x4B, 0x8F, 0xA8, 0xE9, 0x19, 0x97, 0x21, 0xE9, 0x84))
                .read(listOf(0, 0, 1, 1, 5, 0, 0, 0, 3, 137))
                .build()
        var (client, conn) = handshake(io)
        val req1 = client.get("https://http2.akamai.com")
        conn.drive(req1).expect("req1")
        val req2 = client.get("https://http2.akamai.com")
        conn.drive(req2).expect("req1")
    }

    @kotlin.test.Test
    public fun serverSettingsHeaderTableSize() {
        // A client sets the SETTINGS_HEADER_TABLE_SIZE to 0, test that the
        // server doesn't send indexed headers.
        traceInit()
        val io =
            Builder
                .new()
                .read(MAGIC_PREFACE)
                .read(listOf(0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 0x1, 0, 0, 0, 0))
                .write(SETTINGS)
                .write(SETTINGS_ACK)
                .read(SETTINGS_ACK)
                .read(listOf(0, 0, 0x10, 1, 5, 0, 0, 0, 1, 0x82, 0x87, 0x41, 0x8B, 0x9D, 0x29, 0xAC, 0x4B, 0x8F, 0xA8, 0xE9, 0x19, 0x97, 0x21, 0xE9, 0x84))
                .write(listOf(0, 0, 7, 1, 5, 0, 0, 0, 1, 32, 136, 0, 129, 31, 129, 143))
                .build()
        val srv = io.github.kotlinmania.h2.h2tests.tests.clientrequest.handshake(io)
        var (req, stream) = srv.accept().unwrap().unwrap()
        val rsp =
            Response
                .builder()
                .status(200)
                .header("a", "b")
                .body(Unit)
                .unwrap()
        stream.sendResponse(rsp, true).unwrap()
        check(srv.accept() == null)
    }

    @kotlin.test.Test
    public fun writeZeroReturnsWriteZeroErr() {
        traceInit()
        var (io, srv) = Mock.new()
        val zeroWrites = AtomicBool.new(false)
        val io1 = ZeroWriteIo(inner = io, zeroWrites = zeroWrites.clone())
        val (doneTx, doneRx) = channel()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                // 2. Receive the request and respond.
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
                // 6. The client's write side is dead; it can send nothing further.
                // Wait for it to observe the connection error before dropping the
                // mock, which would close the read side too.
            }
        val client1 =
            run {
                var (client, conn) = handshake(io1)
                // 1. Send a request while the transport still accepts writes.
                val request =
                    Request
                        .builder()
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                // 3. Complete the round trip
                val response1 = conn.drive(response).expect("response")
                check(response1.status() == StatusCode.OK)
                // 4. The transport's write side dies: every write from now on
                // returns Ok(0).
                zeroWrites.store(true, Ordering.SeqCst)
                // 5. Queue a second request; driving the connection must fail with
                // WriteZero rather than re-polling the zero-length write forever.
                val request1 =
                    Request
                        .builder()
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                val (response2, _) = client.sendRequest(request1, true).unwrap()
                val err = conn.expectErr("connection must error on zero-length write")
                check(err.getIo().unwrap().kind() == ErrorKind.WriteZero)
                doneTx.send(Unit).unwrap()
            }
        Join(srv1, client1)
    }
}
