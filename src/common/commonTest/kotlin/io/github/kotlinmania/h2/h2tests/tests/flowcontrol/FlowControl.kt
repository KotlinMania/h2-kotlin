// port-lint: tests tests/flow_control.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2.h2tests.tests.flowcontrol

import io.github.kotlinmania.client.SendRequest
import io.github.kotlinmania.client.handshake
import io.github.kotlinmania.frame.DEFAULT_INITIAL_WINDOW_SIZE
import io.github.kotlinmania.frame.Headers
import io.github.kotlinmania.frame.Ping
import io.github.kotlinmania.frame.Reset
import io.github.kotlinmania.frame.Settings
import io.github.kotlinmania.futures.StreamExt
import io.github.kotlinmania.futures.TryStreamExt
import io.github.kotlinmania.futures.channel.oneshot
import io.github.kotlinmania.futures.future.Join
import io.github.kotlinmania.h2.RecvStream
import io.github.kotlinmania.h2.frames.Data
import io.github.kotlinmania.h2.h2support.src.assert.assertDefaultSettings
import io.github.kotlinmania.h2.h2support.src.frames.Mock
import io.github.kotlinmania.h2.h2support.src.frames.calm
import io.github.kotlinmania.h2.h2support.src.frames.cancel
import io.github.kotlinmania.h2.h2support.src.frames.data
import io.github.kotlinmania.h2.h2support.src.frames.eos
import io.github.kotlinmania.h2.h2support.src.frames.field
import io.github.kotlinmania.h2.h2support.src.frames.flowControl
import io.github.kotlinmania.h2.h2support.src.frames.headers
import io.github.kotlinmania.h2.h2support.src.frames.initialWindowSize
import io.github.kotlinmania.h2.h2support.src.frames.intoParts
import io.github.kotlinmania.h2.h2support.src.frames.method
import io.github.kotlinmania.h2.h2support.src.frames.padded
import io.github.kotlinmania.h2.h2support.src.frames.ping
import io.github.kotlinmania.h2.h2support.src.frames.pong
import io.github.kotlinmania.h2.h2support.src.frames.protocolError
import io.github.kotlinmania.h2.h2support.src.frames.reason
import io.github.kotlinmania.h2.h2support.src.frames.request
import io.github.kotlinmania.h2.h2support.src.frames.reset
import io.github.kotlinmania.h2.h2support.src.frames.response
import io.github.kotlinmania.h2.h2support.src.frames.settings
import io.github.kotlinmania.h2.h2support.src.frames.settingsAck
import io.github.kotlinmania.h2.h2support.src.frames.status
import io.github.kotlinmania.h2.h2support.src.frames.streamClosed
import io.github.kotlinmania.h2.h2support.src.frames.windowUpdate
import io.github.kotlinmania.h2.h2support.src.futureext.join
import io.github.kotlinmania.h2.h2support.src.futureext.join4
import io.github.kotlinmania.h2.h2support.src.mock.idleMs
import io.github.kotlinmania.h2.h2support.src.raw.push
import io.github.kotlinmania.h2.h2support.src.traceInit
import io.github.kotlinmania.h2.h2support.src.util.concat
import io.github.kotlinmania.h2.h2support.src.util.waitForCapacity
import io.github.kotlinmania.h2.h2support.src.util.yieldOnce
import io.github.kotlinmania.h2.h2tests.tests.clientrequest.SETTINGS_ACK
import io.github.kotlinmania.h2.h2tests.tests.goaway.goAway
import io.github.kotlinmania.h2support.prelude.*
import io.github.kotlinmania.http.request.builder
import io.github.kotlinmania.http.request.get
import io.github.kotlinmania.http.request.post
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.mockio.Builder
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.withCapacity
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.forget
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.num.saturatingSub
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicU8
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.compareExchange
import io.github.kotlinmania.rustlang.core.sync.atomic.getMut
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.swap
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.std.sync.barrier.Barrier
import io.github.kotlinmania.thread.spawn
import io.github.kotlinmania.tokio.sync.mpsc.unboundedChannel
import io.github.kotlinmania.tokio.sync.oneshot.channel
import io.github.kotlinmania.tokio.time.timeout
import io.github.kotlinmania.tokioio.ReadBuf

public val LOST_WAKE_FIRST_DATA: List<UByte> = "lost-wakeup-first-data".encodeToByteArray().map { it.toUByte() }

public val LOST_WAKE_SECOND_DATA: List<UByte> = "lost-wakeup-second-data".encodeToByteArray().map { it.toUByte() }

public open class FlushInterleave(
    public var state: AtomicU8,
    public var entered: Barrier,
    public var resume: Barrier,
) {
    public open fun clone(): FlushInterleave = FlushInterleave(state, entered, resume)

    public open fun arm() {
        check(this.state.swap(1u.toUByte(), Ordering.SeqCst) == 0u.toUByte())
    }

    public open fun observeWrite(buf: List<UByte>) {
        if (buf.windows(LOST_WAKE_FIRST_DATA.size).any({ window -> window == LOST_WAKE_FIRST_DATA })) {
            this.state.compareExchange(1u.toUByte(), 2u.toUByte(), Ordering.SeqCst, Ordering.SeqCst)
        }
    }

    public open fun blockFlush() {
        if (this.state.compareExchange(2u.toUByte(), 0u.toUByte(), Ordering.SeqCst, Ordering.SeqCst).isOk()) {
            this.entered.wait()
            this.resume.wait()
        }
    }

    public open fun waitForFlush() {
        this.entered.wait()
    }

    public open fun resumeFlush() {
        this.resume.wait()
    }

    public companion object {
        public fun new(): FlushInterleave = FlushInterleave(state = AtomicU8.new(0u.toUByte()), entered = Barrier.new(2), resume = Barrier.new(2))
    }
}

public open class FlushInterleaveIo(
    public var inner: Mock,
    public var interleave: FlushInterleave,
) : AsyncRead,
    AsyncWrite {
    public open fun pollRead(cx: Context, buf: ReadBuf): Poll<Result<Unit, Error>> = Pin.new(this.getMut().inner).pollRead(cx, buf)

    public open fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> {
        val thisRef = this.getMut()
        thisRef.interleave.observeWrite(buf)
        return Pin.new(thisRef.inner).pollWrite(cx, buf)
    }

    public open fun pollFlush(cx: Context): Poll<Result<Unit, Error>> {
        val thisRef = this.getMut()
        thisRef.interleave.blockFlush()
        return Pin.new(thisRef.inner).pollFlush(cx)
    }

    public open fun pollShutdown(cx: Context): Poll<Result<Unit, Error>> = Pin.new(this.getMut().inner).pollShutdown(cx)

    public companion object
}

public class FlowControlTests {
    // In this case, the stream & connection both have capacity, but capacity is not
    // explicitly requested.
    @kotlin.test.Test
    public fun sendDataWithoutRequestingCapacity() {
        traceInit()
        val payload = Vec.fromElem(0, 1024)
        val mock =
            Builder
                .new()
                .handshake()
                .write(listOf(0, 0, 16, 1, 4, 0, 0, 0, 1, 131, 135, 65, 139, 157, 41, 172, 75, 143, 168, 233, 25, 151, 33, 233, 132))
                .write(listOf(0, 4, 0, 0, 1, 0, 0, 0, 1))
                .write((payload).asSlice())
                .write(SETTINGS_ACK)
                .read(listOf(0, 0, 1, 1, 5, 0, 0, 0, 1, 0x89))
                .build()
        var (client, h2) = handshake(mock)
        val request =
            Request
                .builder()
                .method(Method.POST)
                .uri("https://http2.akamai.com/")
                .body(Unit)
                .unwrap()
        var (response, stream) = client.sendRequest(request, false).unwrap()
        // The capacity should be immediately allocated
        check(stream.capacity() == 0)
        // Send the data
        stream.sendData(payload.into(), true).unwrap()
        // Get the response
        val resp = h2.run(response).unwrap()
        check(resp.status() == StatusCode.NO_CONTENT)
        h2.unwrap()
    }

    @kotlin.test.Test
    public fun releaseCapacitySendsWindowUpdate() {
        traceInit()
        val payload = Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)
        val payloadLen = payload.len()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, (payload).asSlice()))
                srv.sendFrame(Data(1, (payload).asSlice()))
                srv.sendFrame(Data(1, (payload).asSlice()))
                srv.recvFrame(windowUpdate(0, 32768u))
                srv.recvFrame(windowUpdate(1, 32768u))
                srv.sendFrame(Data(1, (payload).asSlice()).eos())
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req =
                    run {
                        val resp = client.sendRequest(request, true).unwrap().first.unwrap()
                        // Get the response
                        check(resp.status() == StatusCode.OK)
                        val body = resp.intoParts().second
                        // read some body to use up window size to below half
                        val buf = body.data().unwrap().unwrap()
                        check(buf.len() == payloadLen)
                        val buf1 = body.data().unwrap().unwrap()
                        check(buf1.len() == payloadLen)
                        val buf2 = body.data().unwrap().unwrap()
                        check(buf2.len() == payloadLen)
                        body.flowControl().releaseCapacity(buf2.len() * 2).unwrap()
                        val buf3 = body.data().unwrap().unwrap()
                        check(buf3.len() == payloadLen)
                    }
                join(run {
                    h2.unwrap()
                }, req)
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun windowUpdatesIncludePaddedLength() {
        // Our manual way of sending padding frames, not supported publicly
        val PAYLOAD_LEN: Int = 16378
        traceInit()
        // 16_384; does padding + payload count for max frame size?
        val payload = Vec.withCapacity(PAYLOAD_LEN + 6)
        payload.push(5)
        payload.extendFromSlice(List(PAYLOAD_LEN) { 122u.toUByte() })
        payload.extendFromSlice(List(5) { 48u.toUByte() })
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, (payload).asSlice()).padded())
                srv.sendFrame(Data(1, (payload).asSlice()).padded())
                srv.sendFrame(Data(1, (payload).asSlice()).padded())
                // the other 6 was auto-released earlier
                srv.recvFrame(windowUpdate(0, 32774u))
                srv.recvFrame(windowUpdate(1, 32774u))
                srv.sendFrame(Data(1, (payload).asSlice()).padded().eos())
                // but not double released here
                srv.recvFrame(windowUpdate(0, 32762u))
                // and no one cares about closed stream window
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req =
                    run {
                        val resp = client.sendRequest(request, true).unwrap().first.unwrap()
                        // Get the response
                        check(resp.status() == StatusCode.OK)
                        val body = resp.intoParts().second
                        // read some body to use up window size to below half
                        val buf = body.data().unwrap().unwrap()
                        check(buf.len() == PAYLOAD_LEN)
                        val buf1 = body.data().unwrap().unwrap()
                        check(buf1.len() == PAYLOAD_LEN)
                        val buf2 = body.data().unwrap().unwrap()
                        check(buf2.len() == PAYLOAD_LEN)
                        body.flowControl().releaseCapacity(buf2.len() * 2).unwrap()
                        val buf3 = body.data().unwrap().unwrap()
                        check(buf3.len() == PAYLOAD_LEN)
                        drop(body)
                        idleMs(20uL)
                    }
                Join(run {
                    h2.unwrap()
                }, req)
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun releaseCapacityOfSmallAmountDoesNotSendWindowUpdate() {
        traceInit()
        val payload = List(16) { 0u.toUByte() }
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, payload).eos())
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req =
                    run {
                        val resp = client.sendRequest(request, true).unwrap().first.unwrap()
                        // Get the response
                        check(resp.status() == StatusCode.OK)
                        val body = resp.intoParts().second
                        check(!body.isEndStream())
                        val buf = body.data().unwrap().unwrap()
                        // read the small body and then release it
                        check(buf.len() == 16)
                        body.flowControl().releaseCapacity(buf.len()).unwrap()
                        val buf1 = body.data()
                        check(buf1 == null)
                    }
                Join(h2.unwrap(), req)
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun expandWindowSendsWindowUpdate() {}

    @kotlin.test.Test
    public fun expandWindowCallsAreCoalesced() {}

    @kotlin.test.Test
    public fun recvDataOverflowsConnectionWindow() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                // fill the whole window
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16383, PrimitiveLayouts.U8)))
                // this frame overflows the window!
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 128, PrimitiveLayouts.U8)).eos())
                // expecting goaway for the conn, not stream
                srv.recvFrame(goAway(0).flowControl())
                // connection is ended by client
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req =
                    run {
                        val resp = client.sendRequest(request, true).unwrap().first.unwrap()
                        check(resp.status() == StatusCode.OK)
                        val body = resp.intoParts().second
                        val res = concat(body)
                        val err = res.unwrapErr()
                        check(err.toString() == "connection error detected: flow-control protocol violated")
                    }
                // client should see a flow control error
                val conn =
                    run {
                        val res1 = h2
                        val err1 = res1.unwrapErr()
                        check(err1.toString() == "connection error detected: flow-control protocol violated")
                    }
                Join(conn, req)
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun recvDataOverflowsStreamWindow() {
        // this tests for when streams have smaller windows than their connection
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                srv.assertClientHandshake()
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                // fill the whole window
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                // this frame overflows the window!
                srv.sendFrame(Data(1, List(16) { 0u.toUByte() }).eos())
                srv.recvFrame(reset(1).flowControl())
            }
        val h2 =
            run {
                var (client, conn) = io.github.kotlinmania.client.Builder.new().initialWindowSize(16384).handshake<Bytes>(io).unwrap()
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req =
                    run {
                        val resp = client.sendRequest(request, true).unwrap().first.unwrap()
                        check(resp.status() == StatusCode.OK)
                        val body = resp.intoParts().second
                        val res = concat(body)
                        val err = res.unwrapErr()
                        check(err.toString() == "stream error detected: flow-control protocol violated")
                    }
                Join(conn.unwrap(), req)
            }
        Join(mock, h2)
    }

    @kotlin.test.Test
    public fun recvWindowUpdateCausesOverflow() {
        // A received window update causes the window to overflow.
    }

    @kotlin.test.Test
    public fun streamErrorReleaseConnectionCapacity() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                // we're sending the wrong content-length
                srv.sendFrame(headers(1).response(200).field("content-length", (16384 * 3).toString()))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 10, PrimitiveLayouts.U8)).eos())
                // mismatched content-length is a protocol error
                srv.recvFrame(reset(1).protocolError())
                // but then the capacity should be released automatically
                srv.recvFrame(windowUpdate(0, 16384u * 2u + 10u))
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req =
                    run {
                        val resp = client.sendRequest(request, true).unwrap().first.expect("response")
                        check(resp.status() == StatusCode.OK)
                        val body = resp.intoParts().second
                        val cap = body.flowControl().clone()
                        val toRelease = 16384 * 2
                        var shouldRecvBytes = toRelease
                        var shouldRecvFrames = 2
                        val err =
                            body.tryForEach({ bytes -> run {
                                shouldRecvBytes -= bytes.len()
                                shouldRecvFrames -= 1
                                if (shouldRecvBytes == 0) {
                                    check(shouldRecvFrames == 0)
                                }
                                Result.Ok<Unit, Any?>(Unit)
                            } }).expectErr("body")
                        check(err.toString() == "stream error detected: unspecific protocol error detected")
                        cap.releaseCapacity(toRelease).expect("release_capacity")
                    }
                conn.drive(req)
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun recvStreamDropReleasesOnlyBufferedConnectionCapacity() {
        val FRAME_LEN: Int = 16384
        val TOTAL_LEN: Int = FRAME_LEN * 2
        traceInit()
        // Exercise all relationships between buffered and in-flight capacity:
        // equal, buffered > in-flight, and buffered < in-flight.
        for (readFrames in 0..1) {
            for (releasedFrames in 0..1) {
                val expectedUsed = readFrames.saturatingSub(releasedFrames) * FRAME_LEN
                var (io, peer) = Mock.new()
                val peer1 =
                    run {
                        peer.assertServerHandshake()
                        peer.sendFrame(headers(1).request("POST", "https://example.com/"))
                        for (unused in 0 until 2) {
                            peer.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), FRAME_LEN, PrimitiveLayouts.U8)))
                        }
                        peer.recvFrame(windowUpdate(0, (TOTAL_LEN - expectedUsed).toUInt()))
                        if (releasedFrames > 0) {
                            peer.recvFrame(windowUpdate(1, FRAME_LEN.toUInt()))
                        }
                    }
                val server1 =
                    run {
                        val server = io.github.kotlinmania.h2.h2tests.tests.clientrequest.handshake(io)
                        val (request, respond) = server.next()!!.unwrap()
                        val body = request.intoBody()
                        for (unused1 in 0 until readFrames) {
                            check(body.data().unwrap().unwrap().len() == FRAME_LEN)
                        }
                        val flow = body.flowControl().clone()
                        for (unused2 in 0 until releasedFrames) {
                            flow.releaseCapacity(FRAME_LEN).unwrap()
                        }
                        drop(body)
                        check(flow.usedCapacity() == expectedUsed)
                        server.next()
                    }
                Join(peer1, server1)
            }
        }
    }

    // Regression test for Note
    @kotlin.test.Test
    public fun paddedDataStreamErrorReleasesConnectionCapacity() {
        traceInit()
        var (io, srv) = Mock.new()
        // Padded EOS frame: 1 byte padLen + 8 bytes data + 1 byte padding.
        // flowControlledLen = 10, payload (data only) = 8.
        val paddedEos = Vec.fromElem(0u.toUByte(), 10, PrimitiveLayouts.U8)
        paddedEos.set(0, 1u.toUByte())
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                // Wrong content-length triggers a stream error on the padded EOS frame.
                srv.sendFrame(headers(1).response(200).field("content-length", (16384 * 3).toString()))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, (paddedEos).asSlice()).padded().eos())
                srv.recvFrame(reset(1).protocolError())
                // Released capacity must include the padded frame's full
                // flowControlledLen (10), not just its payload (8).
                srv.recvFrame(windowUpdate(0, 16384u * 2u + 10u))
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req =
                    run {
                        val resp = client.sendRequest(request, true).unwrap().first.expect("response")
                        check(resp.status() == StatusCode.OK)
                        val body = resp.intoParts().second
                        val cap = body.flowControl().clone()
                        val toRelease = 16384 * 2
                        var shouldRecvBytes = toRelease
                        var shouldRecvFrames = 2
                        val err =
                            body.tryForEach({ bytes -> run {
                                shouldRecvBytes -= bytes.len()
                                shouldRecvFrames -= 1
                                if (shouldRecvBytes == 0) {
                                    check(shouldRecvFrames == 0)
                                }
                                Result.Ok<Unit, Any?>(Unit)
                            } }).expectErr("body")
                        check(err.toString() == "stream error detected: unspecific protocol error detected")
                        cap.releaseCapacity(toRelease).expect("release_capacity")
                    }
                conn.drive(req)
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    // Regression test for Note
    @kotlin.test.Test
    public fun paddedDataOnForgottenStreamReleasesConnectionCapacity() {
        traceInit()
        var (io, srv) = Mock.new()
        // Padded frame: 1 byte padLen + 16378 bytes data + 5 bytes padding.
        // flowControlledLen = 16384, payload (data only) = 16378.
        val padded = Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)
        padded.set(0, 5u.toUByte())
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(reset(1).cancel())
                // Wait for the reset to expire so the stream is forgotten.
                idleMs(50uL)
                srv.pingPong(UByteArray(8) { 1u.toUByte() })
                // Stream 1 has been evicted. Send a padded DATA frame for it.
                srv.sendFrame(Data(1, (padded).asSlice()).padded().eos())
                // Released capacity must cover both frames using their full
                // flowControlledLen. There used to be a bug where the padded
                // frame would release only 16378 (payload) instead of 16384.
                srv.recvFrame(windowUpdate(0, 16384u * 2u))
                srv.recvFrame(reset(1).streamClosed())
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.Builder.new().resetStreamDuration(Duration.fromMillis(10uL)).handshake<Bytes>(io).expect("handshake")
                val req =
                    run {
                        val resp = (client.get("https://example.com/") ?: error("response"))
                        check(resp.status() == StatusCode.OK)
                        // This drop sends RST_STREAM(CANCEL)
                        drop(resp)
                    }
                val conn1 = Box.pin(conn.expect("client"))
                conn1.drive(req)
                conn1
                drop(client)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun streamCloseByDataFrameReleasesCapacity() {
        traceInit()
        var (io, srv) = Mock.new()
        val windowSize = DEFAULT_INITIAL_WINDOW_SIZE.toInt()
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                // Send request
                var (resp1, s1) = client.sendRequest(request, false).unwrap()
                // This effectively reserves the entire connection window
                s1.reserveCapacity(windowSize)
                // The capacity should be immediately available as nothing else is
                // happening on the stream.
                val s11 = h2.drive(waitForCapacity(s1, windowSize))
                val request1 =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                // Create a second stream
                var (resp2, s2) = client.sendRequest(request1, false).unwrap()
                // Request capacity
                s2.reserveCapacity(5)
                // There should be no available capacity (as it is being held up by
                // the previous stream
                check(s2.capacity() == 0)
                // Closing the previous stream by sending an empty data frame will
                // release the capacity to s2
                s11.sendData("", true).unwrap()
                // The capacity should be available
                val s21 = h2.drive(waitForCapacity(s2, 5))
                // Send the frame
                s21.sendData("hello", true).unwrap()
                // Drive both streams to prevent the handles from being dropped
                // (which will send a RST_STREAM) before the connection is closed.
                h2.drive(resp1).unwrap()
                h2.drive(resp2).unwrap()
            }
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://http2.akamai.com/"))
                srv.sendFrame(headers(1).response(200))
                srv.recvFrame(headers(3).request("POST", "https://http2.akamai.com/"))
                srv.sendFrame(headers(3).response(200))
                srv.recvFrame(Data(1, "".encodeToByteArray().map { it.toUByte() }).eos())
                srv.recvFrame(Data(3, "hello".encodeToByteArray().map { it.toUByte() }).eos())
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun streamCloseByTrailersFrameReleasesCapacity() {
        traceInit()
        var (io, srv) = Mock.new()
        val windowSize = DEFAULT_INITIAL_WINDOW_SIZE.toInt()
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                // Send request
                var (resp1, s1) = client.sendRequest(request, false).unwrap()
                // This effectively reserves the entire connection window
                s1.reserveCapacity(windowSize)
                val s11 = h2.drive(waitForCapacity(s1, windowSize))
                val request1 =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                // Create a second stream
                var (resp2, s2) = client.sendRequest(request1, false).unwrap()
                // Request capacity
                s2.reserveCapacity(5)
                // There should be no available capacity (as it is being held up by
                // the previous stream
                check(s2.capacity() == 0)
                // Closing the previous stream by sending a trailers frame will
                // release the capacity to s2
                s11.sendTrailers(Unit).unwrap()
                // The capacity should be available
                val s21 = h2.drive(waitForCapacity(s2, 5))
                // Send the frame
                s21.sendData("hello", true).unwrap()
                // Drive both streams to prevent the handles from being dropped
                // (which will send a RST_STREAM) before the connection is closed.
                h2.drive(resp1).unwrap()
                h2.drive(resp2).unwrap()
            }
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                // Get the first frame
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://http2.akamai.com/"))
                srv.sendFrame(headers(1).response(200))
                srv.recvFrame(headers(3).request("POST", "https://http2.akamai.com/"))
                srv.sendFrame(headers(3).response(200))
                srv.recvFrame(headers(1).eos())
                srv.recvFrame(Data(3, "hello".encodeToByteArray().map { it.toUByte() }).eos())
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun streamCloseBySendResetFrameReleasesCapacity() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)).eos())
                srv.recvFrame(windowUpdate(0, 16384u * 2u))
                srv.recvFrame(headers(3).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(3).response(200).eos())
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                run {
                    val request =
                        Request
                            .builder()
                            .uri("https://http2.akamai.com/")
                            .body(Unit)
                            .unwrap()
                    val (resp, _) = client.sendRequest(request, true).unwrap()
                    conn.drive(resp)
                    // ^-- ignore the response body
                }
                val resp2 = run {
                    val request1 =
                        Request
                            .builder()
                            .uri("https://http2.akamai.com/")
                            .body(Unit)
                            .unwrap()
                    val (resp1, _) = client.sendRequest(request1, true).unwrap()
                    drop(client)
                    resp1
                }
                conn.drive(resp2)
                conn.expect("client conn")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun streamCloseByRecvResetFrameReleasesCapacity() {}

    @kotlin.test.Test
    public fun recvWindowUpdateOnStreamClosedByDataFrame() {
        traceInit()
        var (io, srv) = Mock.new()
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                // Wait for the response
                val response1 = h2.drive(response).unwrap()
                check(response1.status() == StatusCode.OK)
                // Send a data frame, this will also close the connection
                stream.sendData("hello", true).unwrap()
                // keep `stream` from being dropped in order to prevent
                // it from sending an RST_STREAM frame.
                //
                // i know this is kind of evil, but it's necessary to
                // ensure that the stream is closed by the EOS frame,
                // and not by the RST_STREAM.
                forget(stream)
                // Wait for the connection to close
                h2.unwrap()
            }
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://http2.akamai.com/"))
                srv.sendFrame(headers(1).response(200))
                srv.recvFrame(Data(1, "hello").eos())
                srv.sendFrame(windowUpdate(1, 5u))
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun smallDataFramesReclaimedBeforeBufferingNext() {
        traceInit()
        var (io, srv) = Mock.new()
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                stream.sendData("hello", false).unwrap()
                stream.sendData("world", true).unwrap()
                val response1 = h2.drive(response).unwrap()
                check(response1.status() == StatusCode.NO_CONTENT)
                h2.unwrap()
            }
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://http2.akamai.com/"))
                srv.recvFrame(Data(1, "hello"))
                srv.recvFrame(Data(1, "world").eos())
                srv.sendFrame(headers(1).response(204).eos())
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun sendEnqueuedDuringUnlockedFlushWakesConnection() {
        traceInit()
        var (io, srv) = Mock.new()
        val interleave = FlushInterleave.new()
        val io1 = FlushInterleaveIo(inner = io, interleave = interleave.clone())
        val (headersReceivedTx, headersReceivedRx) = channel()
        val h21 =
            run {
                var (client, h2) = handshake(io1)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                // Ensure the connection has finished flushing HEADERS and registered
                // its stream waker before the first DATA frame consumes that waker.
                h2.drive(headersReceivedRx).unwrap()
                interleave.arm()
                stream.sendData(LOST_WAKE_FIRST_DATA.into(), false).unwrap()
                val producerInterleave = interleave.clone()
                val producer =
                    spawn({
                        producerInterleave.waitForFlush()
                        val result = stream.sendData(LOST_WAKE_SECOND_DATA.into(), true)
                        producerInterleave.resumeFlush()
                        result.unwrap()
                    })
                val response1 = run {
                    // Suppress unrelated/spurious connection polls so only a wake
                    // registered during the critical flush interval can make progress.
                    val wokenH2 = (h2).wakened()
                    timeout(Duration.fromSecs(5uL), wokenH2.drive(response)).expect("connection was not woken for DATA queued during flush").unwrap()
                }
                check(response1.status() == StatusCode.NO_CONTENT)
                producer.join().unwrap()
                drop(client)
                h2.unwrap()
            }
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://http2.akamai.com/"))
                headersReceivedTx.send(Unit).unwrap()
                srv.recvFrame(Data(1, LOST_WAKE_FIRST_DATA))
                srv.recvFrame(Data(1, LOST_WAKE_SECOND_DATA).eos())
                srv.sendFrame(headers(1).response(204).eos())
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun reservedCapacityAssignedInMultiWindowUpdates() {
        traceInit()
        var (io, srv) = Mock.new()
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                // Consume the capacity
                val payload = Vec.fromElem(0, DEFAULT_INITIAL_WINDOW_SIZE.toInt())
                stream.sendData(payload.into(), false).unwrap()
                // Reserve more data than we want
                stream.reserveCapacity(10)
                val stream1 = h2.drive(waitForCapacity(stream, 5))
                stream1.sendData("hello", false).unwrap()
                stream1.sendData("world", true).unwrap()
                val response1 = h2.drive(response).unwrap()
                check(response1.status() == StatusCode.NO_CONTENT)
                // Wait for the connection to close
                h2.unwrap()
            }
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://http2.akamai.com/"))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16383, PrimitiveLayouts.U8)))
                idleMs(100uL)
                // Increase the connection window
                srv.sendFrame(windowUpdate(0, 10u))
                // Incrementally increase the stream window
                srv.sendFrame(windowUpdate(1, 4u))
                idleMs(50uL)
                srv.sendFrame(windowUpdate(1, 1u))
                // Receive first chunk
                srv.recvFrame(Data(1, "hello"))
                srv.sendFrame(windowUpdate(1, 5u))
                // Receive second chunk
                srv.recvFrame(Data(1, "world").eos())
                srv.sendFrame(headers(1).response(204).eos())
                //
                // .recvFrame(frames.data(1, "hello").eos())
                // .sendFrame(frames.windowUpdate(1, 5))
                //
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun connectionNotifiedOnReleasedCapacity() {
        traceInit()
        var (io, srv) = Mock.new()
        // We're going to run the connection on a thread in order to isolate task
        // notifications. This test is here, in part, to ensure that the connection
        // receives the appropriate notifications to send out window updates.
        var (tx, rx) = unboundedChannel()
        // Because threading is fun
        val (settingsTx, settingsRx) = channel()
        val (th1Tx, th1Rx) = channel()
        io.github.kotlinmania.tokio.spawn(run {
            val settings = srv.assertClientHandshake()
            assertDefaultSettings(settings)
            settingsTx.send(Unit).unwrap()
            // Get the first request
            srv.recvFrame(headers(1).request("GET", "https://example.com/a").eos())
            // Get the second request
            srv.recvFrame(headers(3).request("GET", "https://example.com/b").eos())
            // Send the first response
            srv.sendFrame(headers(1).response(200))
            // Send the second response
            srv.sendFrame(headers(3).response(200))
            // Fill the connection window
            srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)).eos())
            idleMs(100uL)
            srv.sendFrame(Data(3, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)).eos())
            // The window update is sent
            srv.recvFrame(windowUpdate(0, 16384u))
            th1Tx.send(Unit).unwrap()
        })
        val (th2Tx, th2Rx) = channel()
        var (client, h2) = handshake(io)
        h2.drive(settingsRx).unwrap()
        val request = Request.get("https://example.com/a").body(Unit).unwrap()
        tx.send(client.sendRequest(request, true).unwrap().first).unwrap()
        val request1 = Request.get("https://example.com/b").body(Unit).unwrap()
        tx.send(client.sendRequest(request1, true).unwrap().first).unwrap()
        io.github.kotlinmania.tokio.spawn(run {
            // Run the connection to completion
            h2.unwrap()
            th2Tx.send(Unit).unwrap()
            drop(client)
        })
        // Get the two requests
        val a = rx.recv().unwrap()
        val b = rx.recv().unwrap()
        // Get the first response
        val response = a.unwrap()
        check(response.status() == StatusCode.OK)
        var (_, a1) = response.intoParts()
        // Get the next chunk
        val chunk = a1.data().unwrap()
        check(16384 == chunk.unwrap().len())
        // Get the second response
        val response1 = b.unwrap()
        check(response1.status() == StatusCode.OK)
        var (_, b1) = response1.intoParts()
        // Get the next chunk
        val chunk1 = b1.data().unwrap()
        check(16384 == chunk1.unwrap().len())
        // Wait a bit
        idleMs(100uL)
        // Release the capacity
        a1.flowControl().releaseCapacity(16384).unwrap()
        th1Rx.unwrap()
        th2Rx.unwrap()
        // Explicitly drop this after the joins so that the capacity doesn't get
        // implicitly released before.
        drop(b1)
    }

    @kotlin.test.Test
    public fun recvSettingsRemovesAvailableCapacity() {
        traceInit()
        var (io, srv) = Mock.new()
        val settings = Settings.default()
        settings.setInitialWindowSize(0)
        val srv1 =
            run {
                val settings1 = srv.assertClientHandshakeWithSettings(settings)
                assertDefaultSettings(settings1)
                srv.recvFrame(headers(1).request("POST", "https://http2.akamai.com/"))
                idleMs(100uL)
                srv.sendFrame(windowUpdate(0, 11u))
                srv.sendFrame(windowUpdate(1, 11u))
                srv.recvFrame(Data(1, "hello world").eos())
                srv.sendFrame(headers(1).response(204).eos())
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                stream.reserveCapacity(11)
                val stream1 = h2.drive(waitForCapacity(stream, 11))
                check(stream1.capacity() == 11)
                stream1.sendData("hello world", true).unwrap()
                val response1 = h2.drive(response).unwrap()
                check(response1.status() == StatusCode.NO_CONTENT)
                // Wait for the connection to close
                // Hold on to the `client` handle to avoid sending a GO_AWAY frame.
                h2.unwrap()
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun recvSettingsKeepsAssignedCapacity() {
        traceInit()
        var (io, srv) = Mock.new()
        val (sentSettings, sentSettingsRx) = io.github.kotlinmania.futures.channel.oneshot.channel()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://http2.akamai.com/"))
                srv.sendFrame(settings().initialWindowSize(64u))
                srv.recvFrame(settingsAck())
                sentSettings.send(Unit).unwrap()
                srv.recvFrame(Data(1, "hello world").eos())
                srv.sendFrame(headers(1).response(204).eos())
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                stream.reserveCapacity(11)
                val f =
                    run {
                        val stream1 = waitForCapacity(stream, 11)
                        sentSettingsRx.expect("rx")
                        stream1.sendData("hello world", true).unwrap()
                        val resp = response.expect("response")
                        check(resp.status() == StatusCode.NO_CONTENT)
                    }
                Join(h2.expect("h2"), f)
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun recvNoInitWindowThenReceiveSomeInitWindow() {
        traceInit()
        var (io, srv) = Mock.new()
        val settings = Settings.default()
        settings.setInitialWindowSize(0)
        val srv1 =
            run {
                val settings1 = srv.assertClientHandshakeWithSettings(settings)
                assertDefaultSettings(settings1)
                srv.recvFrame(headers(1).request("POST", "https://http2.akamai.com/"))
                idleMs(100uL)
                srv.sendFrame(settings().initialWindowSize(10u))
                srv.recvFrame(settingsAck())
                srv.recvFrame(Data(1, "hello worl"))
                idleMs(100uL)
                srv.sendFrame(settings().initialWindowSize(11u))
                srv.recvFrame(settingsAck())
                srv.recvFrame(Data(1, "d").eos())
                srv.sendFrame(headers(1).response(204).eos())
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                stream.reserveCapacity(10)
                val stream1 = h2.drive(waitForCapacity(stream, 10))
                check(stream1.capacity() == 10)
                stream1.sendData("hello world", true).unwrap()
                val response1 = h2.drive(response).unwrap()
                check(response1.status() == StatusCode.NO_CONTENT)
                // Wait for the connection to close
                // Hold on to the `client` handle to avoid sending a GO_AWAY frame.
                h2.unwrap()
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun settingsLoweredCapacityReturnsCapacityToConnection() {
        traceInit()
        var (io, srv) = Mock.new()
        val (tx1, rx1) = io.github.kotlinmania.futures.channel.oneshot.channel()
        val (tx2, rx2) = io.github.kotlinmania.futures.channel.oneshot.channel()
        val windowSize = DEFAULT_INITIAL_WINDOW_SIZE.toInt()
        val (th1Tx, th1Rx) = io.github.kotlinmania.futures.channel.oneshot.channel()
        // Spawn the server on a thread
        io.github.kotlinmania.tokio.spawn(run {
            val settings = srv.assertClientHandshake()
            assertDefaultSettings(settings)
            tx1.send(Unit).unwrap()
            srv.recvFrame(headers(1).request("POST", "https://example.com/one"))
            srv.recvFrame(headers(3).request("POST", "https://example.com/two"))
            idleMs(200uL)
            // Remove all capacity from streams
            srv.sendFrame(settings().initialWindowSize(0u))
            srv.recvFrame(settingsAck())
            // Let stream 3 make progress
            srv.sendFrame(windowUpdate(3, 11u))
            srv.recvFrame(Data(3, "hello world").eos())
            // Wait to get notified
            //
            // A timeout is used here to avoid blocking forever if there is a
            // failure
            timeout(Duration.fromSecs(5uL), rx2).unwrap()
            idleMs(500uL)
            // Reset initial window size
            srv.sendFrame(settings().initialWindowSize(windowSize.toUInt()))
            srv.recvFrame(settingsAck())
            // Get data from first stream
            srv.recvFrame(Data(1, "hello world").eos())
            // Send responses
            srv.sendFrame(headers(1).response(204).eos())
            srv.sendFrame(headers(3).response(204).eos())
            drop(srv)
            th1Tx.send(Unit).unwrap()
        })
        var (client, h2) = handshake(io)
        val (th2Tx, th2Rx) = io.github.kotlinmania.futures.channel.oneshot.channel()
        // Drive client connection
        io.github.kotlinmania.tokio.spawn(run {
            h2.unwrap()
            th2Tx.send(Unit).unwrap()
        })
        // Wait for server handshake to complete.
        timeout(Duration.fromSecs(5uL), rx1).unwrap()
        val request = Request.post("https://example.com/one").body(Unit).unwrap()
        var (resp1, stream1) = client.sendRequest(request, false).unwrap()
        val request1 = Request.post("https://example.com/two").body(Unit).unwrap()
        var (resp2, stream2) = client.sendRequest(request1, false).unwrap()
        // Reserve capacity for stream one, this will consume all connection level
        // capacity
        stream1.reserveCapacity(windowSize)
        val stream11 = waitForCapacity(stream1, windowSize)
        // Now, wait for capacity on the other stream
        stream2.reserveCapacity(11)
        val stream21 = waitForCapacity(stream2, 11)
        // Send data on stream 2
        stream21.sendData("hello world", true).unwrap()
        tx2.send(Unit).unwrap()
        // Wait for capacity on stream 1
        val stream12 = waitForCapacity(stream11, 11)
        stream12.sendData("hello world", true).unwrap()
        // Wait for responses..
        val resp = resp1.unwrap()
        check(resp.status() == StatusCode.NO_CONTENT)
        val resp3 = resp2.unwrap()
        check(resp3.status() == StatusCode.NO_CONTENT)
        th1Rx.unwrap()
        th2Rx.unwrap()
    }

    @kotlin.test.Test
    public fun clientIncreaseTargetWindowSize() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(windowUpdate(0, (2u shl 20) - 65535u))
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                conn.setTargetWindowSize(2 shl 20)
                conn.unwrap()
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun increaseTargetWindowSizeAfterUsingSome() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)).eos())
                srv.recvFrame(windowUpdate(0, (2u shl 20) - 65535u))
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val res = client.sendRequest(request, true).unwrap().first
                val res1 = conn.drive(res).unwrap()
                conn.setTargetWindowSize(2 shl 20)
                // drive an empty future to allow the WINDOW_UPDATE
                // to go out while the response capacity is still in use.
                conn.drive(yieldOnce())
                conn.drive(concat(res1.intoBody()))
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun decreaseTargetWindowSize() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16383, PrimitiveLayouts.U8)).eos())
                srv.recvFrame(windowUpdate(0, 16384u))
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                conn.setTargetWindowSize(16384 * 2)
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val (resp, _) = client.sendRequest(request, true).unwrap()
                val res = conn.drive(resp).expect("response")
                conn.setTargetWindowSize(16384)
                val body = res.intoParts().second
                val cap = body.flowControl().clone()
                val bytes = conn.drive(concat(body)).expect("concat")
                check(bytes.len() == 65535)
                cap.releaseCapacity(bytes.len()).unwrap()
                conn.expect("conn")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun clientUpdateInitialWindowSize() {
        traceInit()
        var (io, srv) = Mock.new()
        val windowSize = DEFAULT_INITIAL_WINDOW_SIZE * 2
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(windowUpdate(0, windowSize - 65535u))
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, Vec.fromElem(97u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(98u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(99u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(settings().initialWindowSize(windowSize))
                srv.sendFrame(settingsAck())
                // we never got a WINDOW_UPDATE, but initial update allows more
                srv.sendFrame(Data(1, Vec.fromElem(100u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(101u.toUByte(), 16384, PrimitiveLayouts.U8)).eos())
            }
        val client1 =
            run {
                // We'll never releaseCapacity back...
                fun data(body: RecvStream, expect: String) {
                    val buf = body.data().expect(expect).expect(expect)
                    check(buf.len() == 16384)
                }
                var (client, conn) = handshake(io)
                conn.setTargetWindowSize(windowSize)
                val resFut = client.get("https://http2.akamai.com/")
                // Receive most of the stream's window...
                val body1 =
                    conn.drive(
                        run {
                            val resp = resFut.expect("response")
                            val body = resp.intoBody()
                            data(body, "data1")
                            data(body, "data2")
                            data(body, "data3")
                            body
                        },
                    )
                // Update the initial window size to double
                conn.setInitialWindowSize(windowSize).expect("update")
                // And then ensure we got the data normally "over" the smaller
                // initialWindowSize...
                val f =
                    run {
                        val body2 = body1
                        data(body2, "data4")
                        data(body2, "data5")
                        check(body2.data() == null) { "eos" }
                    }
                Join(conn.expect("client"), f)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun clientDecreaseInitialWindowSize() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, Vec.fromElem(97u.toUByte(), 100, PrimitiveLayouts.U8)))
                srv.recvFrame(headers(3).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(3).response(200))
                srv.sendFrame(Data(3, Vec.fromElem(97u.toUByte(), 100, PrimitiveLayouts.U8)))
                srv.recvFrame(headers(5).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(5).response(200))
                srv.sendFrame(Data(5, Vec.fromElem(97u.toUByte(), 100, PrimitiveLayouts.U8)))
                srv.recvFrame(settings().initialWindowSize(0u))
                // check settings haven't applied before ACK
                srv.sendFrame(Data(1, Vec.fromElem(97u.toUByte(), 100, PrimitiveLayouts.U8)).eos())
                srv.sendFrame(settingsAck())
                // check stream 3 has no window
                srv.sendFrame(Data(3, Vec.fromElem(97u.toUByte(), 1, PrimitiveLayouts.U8)))
                srv.recvFrame(reset(3).flowControl())
                // check stream 5 can release capacity
                srv.recvFrame(windowUpdate(5, 100u))
                srv.recvFrame(settings().initialWindowSize(16384u))
                srv.sendFrame(settingsAck())
                srv.sendFrame(Data(5, Vec.fromElem(97u.toUByte(), 100, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(5, Vec.fromElem(97u.toUByte(), 100, PrimitiveLayouts.U8)).eos())
            }
        val client1 =
            run {
                fun data(body: RecvStream, expect: String) {
                    val buf = body.data().expect(expect).expect(expect)
                    check(buf.len() == 100)
                }
                fun req(client: SendRequest<Bytes>): RecvStream {
                    val resFut = client.get("https://http2.akamai.com/")
                    // Use some of the recv window
                    val resp = resFut.expect("response")
                    val body = resp.intoBody()
                    data(body, "data1")
                    return body
                }
                var (client, conn) = handshake(io)
                val body1 = conn.drive(req(client))
                val body3 = conn.drive(req(client))
                val body5 = conn.drive(req(client))
                // Remove *all* window size of streams
                conn.setInitialWindowSize(0).expect("update0")
                conn.drive(yieldOnce())
                // stream 1 received before settings ACK
                conn.drive(
                    run {
                        data(body1, "body1 data2")
                        check(body1.isEndStream())
                    },
                )
                // stream 3 received after ACK, which is stream error
                conn.drive(
                    run {
                        body3.data().expect("body3").expectErr("data2")
                    },
                )
                // stream 5 went negative, so release back to 0
                check(body5.flowControl().availableCapacity() == -100)
                check(body5.flowControl().usedCapacity() == 100)
                body5.flowControl().releaseCapacity(100).expect("release_capacity")
                conn.drive(yieldOnce())
                // open up again
                conn.setInitialWindowSize(16384).expect("update16")
                conn.drive(yieldOnce())
                // get stream 5 data after opening up
                conn.drive(
                    run {
                        data(body5, "body5 data2")
                        data(body5, "body5 data3")
                        check(!body3.isEndStream())
                    },
                )
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun clientDecreaseInitialWindowSizeSendsReleasedCapacity() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, Vec.fromElem(97u.toUByte(), 16384, PrimitiveLayouts.U8)))
                // The released 16_384 bytes are below the stream (and connection)
                // WINDOW_UPDATE threshold, so the next frame is the SETTINGS.
                srv.recvFrame(settings().initialWindowSize(1024u))
                srv.sendFrame(settingsAck())
                // After the ACK the stream window is 49_151 - 64_511 = -15_360 while
                // available is 1_024, so the 16_384 released bytes are now owed.
                timeout(Duration.fromSecs(5uL), srv.recvFrame(windowUpdate(1, 16384u))).expect("released stream capacity must be advertised after SETTINGS ACK")
                srv.sendFrame(Data(1, Vec.fromElem(97u.toUByte(), 1024, PrimitiveLayouts.U8)).eos())
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val resp = conn.drive(client.get("https://http2.akamai.com/")).expect("response")
                val body = resp.intoBody()
                val buf = conn.drive(body.data()).expect("data1").expect("data1")
                check(buf.len() == 16384)
                body.flowControl().releaseCapacity(16384).expect("release_capacity")
                conn.drive(yieldOnce())
                conn.setInitialWindowSize(1024).expect("update")
                conn.drive(yieldOnce())
                val buf1 = conn.drive(body.data()).expect("data2").expect("data2")
                check(buf1.len() == 1024)
                check(body.isEndStream())
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun serverTargetWindowSize() {
        traceInit()
        var (io, client) = Mock.new()
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                client.recvFrame(windowUpdate(0, (2u shl 20) - 65535u))
            }
        val srv =
            run {
                val conn = io.github.kotlinmania.h2.h2tests.tests.clientrequest.handshake(io)
                conn.setTargetWindowSize(2 shl 20)
                conn.next()
            }
        Join(srv, client1)
    }

    @kotlin.test.Test
    public fun recvSettingsIncreaseWindowSizeAfterUsingSome() {
        // See https://github.com/hyperium/h2/issues/208
        traceInit()
        var (io, srv) = Mock.new()
        val newWinSize = 16384 * 4
        // 1 bigger than default
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://http2.akamai.com/"))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16383, PrimitiveLayouts.U8)))
                srv.sendFrame(settings().initialWindowSize(newWinSize.toUInt()))
                srv.recvFrame(settingsAck())
                srv.sendFrame(windowUpdate(0, 1u))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 1, PrimitiveLayouts.U8)).eos())
                srv.sendFrame(headers(1).response(200).eos())
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method("POST")
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                var (resp, reqBody) = client.sendRequest(request, false).unwrap()
                reqBody.sendData(Vec.fromElem(0, (newWinSize).toInt()).into(), true).unwrap()
                conn.drive(resp).expect("response")
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun reserveCapacityAfterPeerCloses() {
        // See https://github.com/hyperium/h2/issues/300
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://http2.akamai.com/"))
                // close connection suddenly
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method("POST")
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                var (resp, reqBody) = client.sendRequest(request, false).unwrap()
                conn.drive(
                    run {
                        val result = resp
                        check(result.isErr())
                    },
                )
                // As stated in #300, this would panic because the connection
                // had already been closed.
                reqBody.reserveCapacity(1)
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun resetStreamWaitingForCapacity() {
        fun request(): Request<Unit> =
            Request
                .builder()
                .uri("http://example.com/")
                .body(Unit)
                .unwrap()
        // This tests that receiving a reset on a stream that has some available
        // connection-level window reassigns that window to another stream.
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "http://example.com/"))
                srv.recvFrame(headers(3).request("GET", "http://example.com/"))
                srv.recvFrame(headers(5).request("GET", "http://example.com/"))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16383, PrimitiveLayouts.U8)).eos())
                srv.sendFrame(headers(1).response(200))
                // Assign enough connection window for stream 3...
                srv.sendFrame(windowUpdate(0, 1u))
                // but then reset it.
                srv.sendFrame(reset(3))
                // 5 should use that window instead.
                srv.recvFrame(Data(5, Vec.fromElem(0u.toUByte(), 1, PrimitiveLayouts.U8)).eos())
                srv.sendFrame(headers(5).response(200))
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.Builder.new().handshake<Bytes>(io).expect("handshake")
                var (req1, send1) = client.sendRequest(request(), false).unwrap()
                var (req2, send2) = client.sendRequest(request(), false).unwrap()
                var (req3, send3) = client.sendRequest(request(), false).unwrap()
                // Use up the connection window.
                send1.sendData(Vec.fromElem(0, 65535).into(), true).unwrap()
                // Queue up for more connection window.
                send2.sendData(Vec.fromElem(0, 1).into(), true).unwrap()
                // .. and even more.
                send3.sendData(Vec.fromElem(0, 1).into(), true).unwrap()
                join4(conn.expect("h2"), req1.expect("req1"), req2.unwrapErr(), req3.expect("req3"))
            }
        Join(srv1, client1)
    }

    // Regression test for https://github.com/hyperium/h2/pull/893
    @kotlin.test.Test
    public fun reserveCapacityThenCancelDoesNotLeak() {
        for (explicitReset in booleanArrayOf(true, false)) {
            var (io, srv) = Mock.new()
            val srv1 =
                run {
                    srv.assertClientHandshake()
                    srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                    if (!explicitReset) {
                        srv.sendFrame(headers(1).response(200))
                    }
                    var dataBytes = 0
                    while (true) {
                        val frame = srv.next()!!.unwrap()
                        when (frame) {
                            is Frame.Reset -> {}
                            is Frame.Headers -> {}
                            is Frame.Data -> {
                                val (d) = frame
                                dataBytes += d.payload().len()
                                if (d.isEndStream()) {
                                    break
                                }
                            }
                            else -> {
                                val other = frame
                                error("unexpected: $other")
                            }
                        }
                    }
                    check(dataBytes == 65535)
                    srv.sendFrame(headers(3).response(200).eos())
                }
            val client1 =
                run {
                    var (client, conn) = handshake(io)
                    val request =
                        Request
                            .builder()
                            .method(Method.POST)
                            .uri("https://example.com/")
                            .body(Unit)
                            .unwrap()
                    var (response, stream) = client.sendRequest(request, false).unwrap()
                    stream.reserveCapacity(10)
                    if (explicitReset) {
                        stream.sendReset(Reason.CANCEL)
                        drop(stream)
                        val err = response.unwrapErr()
                        check(err.reason() == Reason.CANCEL)
                    } else {
                        val resp = conn.drive(response).unwrap()
                        check(resp.status() == StatusCode.OK)
                        drop(stream)
                        drop(resp)
                    }
                    // Open a second stream and send a full window of data. If capacity
                    // leaked, this would stall.
                    val request2 =
                        Request
                            .builder()
                            .method(Method.POST)
                            .uri("https://example.com/")
                            .body(Unit)
                            .unwrap()
                    var (response2, stream2) = client.sendRequest(request2, false).unwrap()
                    stream2.sendData(Vec.fromElem(0, 65535).into(), true).unwrap()
                    Join(conn.expect("conn"), run {
                        val resp2 = response2.expect("resp")
                        check(resp2.status() == StatusCode.OK)
                        drop(client)
                    })
                }
            Join(srv1, client1)
        }
    }

    @kotlin.test.Test
    public fun scheduledResetWithBufferedDataSendsRst() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshakeWithSettings(settings().initialWindowSize(0u))
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                srv.sendFrame(headers(1).response(200))
                timeout(Duration.fromSecs(5uL), srv.recvFrame(reset(1).cancel())).expect("RST_STREAM not received within 5s")
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                val resp = conn.drive(response).unwrap()
                check(resp.status() == StatusCode.OK)
                // Buffer data that can never be sent (zero stream window).
                stream.sendData(Vec.fromElem(0u.toUByte(), 10, PrimitiveLayouts.U8).into(), false).unwrap()
                // Drop both handles to schedule a CANCEL reset.
                drop(stream)
                drop(resp)
                conn.unwrap()
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun scheduledResetWithExcessBufferedDataIsCleanedUp() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                srv.assertClientHandshake()
                srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16383, PrimitiveLayouts.U8)))
                srv.sendFrame(windowUpdate(0, 65535u))
                srv.sendFrame(headers(1).response(200))
                srv.recvFrame(reset(1).cancel())
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                // Buffer the full window plus excess. The first 65535 bytes
                // are sent, and the remaining 1000 are stuck.
                stream.sendData(Vec.fromElem(0u.toUByte(), (65535 + 1000).toInt(), PrimitiveLayouts.U8).into(), false).unwrap()
                val resp = conn.drive(response).unwrap()
                check(resp.status() == StatusCode.OK)
                drop(stream)
                drop(resp)
                drop(client)
                timeout(Duration.fromSecs(5uL), conn).expect("connection did not shut down within 5s").unwrap()
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun dataPadding() {
        traceInit()
        var (io, srv) = Mock.new()
        val body = Vec.new<UByte>(PrimitiveLayouts.U8)
        body.push(5)
        body.extendFromSlice(List(100) { 122u.toUByte() })
        body.extendFromSlice(List(5) { 48u.toUByte() })
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "http://example.com/").eos())
                srv.sendFrame(headers(1).response(200).field("content-length", 100))
                srv.sendFrame(Data(1, body.asSlice()).padded().eos())
            }
        val h2 =
            run {
                var (client, conn) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("http://example.com/")
                        .body(Unit)
                        .unwrap()
                // first request is allowed
                val (response, _) = client.sendRequest(request, true).unwrap()
                val fut =
                    run {
                        val resp = response.unwrap()
                        check(resp.status() == StatusCode.OK)
                        val body1 = resp.intoBody()
                        val bytes = concat(body1).unwrap()
                        check(bytes.len() == 100)
                    }
                Join(conn.expect("client"), fut)
            }
        Join(srv1, h2)
    }

    @kotlin.test.Test
    public fun pollCapacityAfterSendDataAndReserve() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshakeWithSettings(settings().initialWindowSize(5u))
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://www.example.com/"))
                srv.sendFrame(headers(1).response(200))
                srv.recvFrame(Data(1, "abcde".encodeToByteArray().map { it.toUByte() }))
                srv.sendFrame(windowUpdate(1, 5u))
                srv.recvFrame(Data(1, "".encodeToByteArray().map { it.toUByte() }).eos())
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://www.example.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                val response1 = h2.drive(response).unwrap()
                check(response1.status() == StatusCode.OK)
                stream.sendData("abcde", false).unwrap()
                stream.reserveCapacity(5)
                // Initial window size was 5 so current capacity is 0 even if we just reserved.
                check(stream.capacity() == 0)
                // This will panic if there is a bug causing h2 to return Ok(0) from pollCapacity.
                val stream1 = h2.drive(waitForCapacity(stream, 5))
                stream1.sendData("", true).unwrap()
                // Wait for the connection to close
                h2.unwrap()
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun pollCapacityAfterSendDataAndReserveWithMaxSendBufferSize() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshakeWithSettings(settings().initialWindowSize(10u))
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://www.example.com/"))
                srv.sendFrame(headers(1).response(200))
                srv.recvFrame(Data(1, "abcde".encodeToByteArray().map { it.toUByte() }))
                srv.sendFrame(windowUpdate(1, 10u))
                srv.recvFrame(Data(1, "".encodeToByteArray().map { it.toUByte() }).eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.Builder.new().maxSendBufferSize(5).handshake<Bytes>(io).unwrap()
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://www.example.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                val response1 = h2.drive(response).unwrap()
                check(response1.status() == StatusCode.OK)
                stream.sendData("abcde", false).unwrap()
                stream.reserveCapacity(5)
                // Initial window size was 10 but with a max send buffer size of 10 in the client,
                // so current capacity is 0 even if we just reserved.
                check(stream.capacity() == 0)
                // This will panic if there is a bug causing h2 to return Ok(0) from pollCapacity.
                val stream1 = h2.drive(waitForCapacity(stream, 5))
                stream1.sendData("", true).unwrap()
                // Wait for the connection to close
                h2.unwrap()
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun maxSendBufferSizeOverflow() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://www.example.com/"))
                srv.sendFrame(headers(1).response(200).eos())
                srv.recvFrame(Data(1, List(10) { 0u.toUByte() }))
                srv.recvFrame(Data(1, listOf()).eos())
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.Builder.new().maxSendBufferSize(5).handshake<Bytes>(io).unwrap()
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://www.example.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                val response1 = conn.drive(response).unwrap()
                check(response1.status() == StatusCode.OK)
                check(stream.capacity() == 0)
                stream.reserveCapacity(10)
                check(stream.capacity() == 5)
                stream.sendData(List(10) { 0 }.into(), false).unwrap()
                stream.reserveCapacity(15)
                check(stream.capacity() == 0)
                stream.sendData(List(0) { 0 }.into(), true).unwrap()
                // Wait for the connection to close
                conn.unwrap()
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun maxSendBufferSizePollCapacityWakesTask() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://www.example.com/"))
                srv.sendFrame(headers(1).response(200).eos())
                srv.recvFrame(Data(1, List(5) { 0u.toUByte() }))
                srv.recvFrame(Data(1, List(5) { 0u.toUByte() }))
                srv.recvFrame(Data(1, List(5) { 0u.toUByte() }))
                srv.recvFrame(Data(1, List(5) { 0u.toUByte() }))
                srv.recvFrame(Data(1, listOf()).eos())
            }
        val client1 =
            run {
                val TO_SEND: Int = 20
                var (client, conn) = io.github.kotlinmania.client.Builder.new().maxSendBufferSize(5).handshake<Bytes>(io).unwrap()
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://www.example.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                val response1 = conn.drive(response).unwrap()
                check(response1.status() == StatusCode.OK)
                check(stream.capacity() == 0)
                stream.reserveCapacity(TO_SEND)
                check(stream.capacity() == 5)
                val t1 =
                    io.github.kotlinmania.tokio.spawn(run {
                        var sent = 0
                        val buf = List(TO_SEND) { 0 }
                        while (true) {
                            when (val matchVal = pollFn({ cx -> stream.pollCapacity(cx) })) {
                                null -> error("no cap")
                                is Result.Err -> {
                                    val e = matchVal.errValue()
                                    error("cap error: $e")
                                }
                                is Result.Ok -> {
                                    val cap = matchVal.okValue()
                                    stream.sendData(Vec.from(buf[sent until (sent + cap)]).into(), false).unwrap()
                                    sent += cap
                                    if (sent >= TO_SEND) {
                                        break
                                    }
                                }
                            }
                        }
                        stream.sendData(Bytes.new(), true).unwrap()
                    })
                // Wait for the connection to close
                conn.unwrap()
                t1.unwrap()
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun pollCapacityWakeupAfterWindowUpdate() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshakeWithSettings(settings().initialWindowSize(10u))
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://www.example.com/"))
                srv.sendFrame(headers(1).response(200))
                srv.recvFrame(Data(1, "abcde".encodeToByteArray().map { it.toUByte() }))
                srv.sendFrame(windowUpdate(1, 5u))
                srv.sendFrame(windowUpdate(1, 5u))
                srv.recvFrame(Data(1, "abcde".encodeToByteArray().map { it.toUByte() }))
                srv.recvFrame(Data(1, "".encodeToByteArray().map { it.toUByte() }).eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.Builder.new().maxSendBufferSize(5).handshake<Bytes>(io).unwrap()
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://www.example.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                val response1 = h2.drive(response).unwrap()
                check(response1.status() == StatusCode.OK)
                stream.sendData("abcde", false).unwrap()
                stream.reserveCapacity(10)
                check(stream.capacity() == 0)
                val stream1 = h2.drive(waitForCapacity(stream, 5))
                h2.drive(idleMs(10uL))
                stream1.sendData("abcde", false).unwrap()
                stream1.reserveCapacity(5)
                check(stream1.capacity() == 0)
                // This will panic if there is a bug causing h2 to return Ok(0) from pollCapacity.
                val stream2 = h2.drive(waitForCapacity(stream1, 5))
                stream2.sendData("", true).unwrap()
                // Wait for the connection to close
                h2.unwrap()
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun windowSizeDoesNotUnderflow() {
        traceInit()
        var (io, client) = Mock.new()
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                // Invalid HEADERS frame (missing mandatory fields).
                client.sendBytes(listOf(0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 1u.toUByte(), 5u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 1u.toUByte()))
                client.sendFrame(settings().initialWindowSize(1329018135u))
                client.sendFrame(settings().initialWindowSize(3809661u))
                client.sendFrame(settings().initialWindowSize(1467177332u))
                client.sendFrame(settings().initialWindowSize(3844989u))
            }
        val srv1 =
            run {
                val builder = io.github.kotlinmania.h2.server.Builder.new()
                val srv = builder.handshake<Bytes>(io).expect("handshake")
                pollFn({ cx -> srv.pollClosed(cx) }).unwrap()
            }
        Join(client1, srv1)
    }

    @kotlin.test.Test
    public fun reclaimReservedCapacity() {
        traceInit()
        var (io, srv) = Mock.new()
        val (depletedTx, depletedRx) = io.github.kotlinmania.futures.channel.oneshot.channel()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://www.example.com/"))
                srv.sendFrame(headers(1).response(200))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16383, PrimitiveLayouts.U8)))
                depletedTx.send(Unit).unwrap()
                // By now, this peer's connection window is completely depleted.
                srv.recvFrame(headers(3).request("POST", "https://www.example.com/"))
                srv.sendFrame(headers(3).response(200))
                srv.recvFrame(reset(1).cancel())
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                var depletingStream = run {
                    val request =
                        Request
                            .builder()
                            .method(Method.POST)
                            .uri("https://www.example.com/")
                            .body(Unit)
                            .unwrap()
                    val (resp, stream) = client.sendRequest(request, false).unwrap()
                    run {
                        val resp1 = h2.drive(resp).unwrap()
                        check(resp1.status() == StatusCode.OK)
                    }
                    stream
                }
                depletingStream.sendData(Vec.fromElem(0, 65535).into(), false).unwrap()
                h2.drive(depletedRx).unwrap()
                // By now, the client knows it has completely depleted the server's
                // connection window.
                depletingStream.reserveCapacity(1)
                var starvedStream = run {
                    val request1 =
                        Request
                            .builder()
                            .method(Method.POST)
                            .uri("https://www.example.com/")
                            .body(Unit)
                            .unwrap()
                    val (resp2, stream1) = client.sendRequest(request1, false).unwrap()
                    run {
                        val resp3 = h2.drive(resp2).unwrap()
                        check(resp3.status() == StatusCode.OK)
                    }
                    stream1
                }
                // The following call puts starvedStream in pendingSend, as the
                // server's connection window is completely empty.
                starvedStream.sendData(Vec.fromElem(0, 1).into(), false).unwrap()
                // This drop should change nothing, as it didn't actually reserve
                // any available connection window, only requested it.
                drop(depletingStream)
                h2.unwrap()
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun capacityNotAssignedToUnopenedStreams() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = Settings.default()
                settings.setMaxConcurrentStreams(1)
                val settings1 = srv.assertClientHandshakeWithSettings(settings)
                assertDefaultSettings(settings1)
                srv.recvFrame(headers(1).request("POST", "https://www.example.com/"))
                srv.recvFrame(Data(1, "hello"))
                srv.recvFrame(Data(1, "world").eos())
                srv.sendFrame(headers(1).response(200).eos())
                srv.recvFrame(headers(3).request("POST", "https://www.example.com/"))
                srv.sendFrame(windowUpdate(0, DEFAULT_INITIAL_WINDOW_SIZE + 10u))
                srv.recvFrame(reset(3).cancel())
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://www.example.com/")
                        .body(Unit)
                        .unwrap()
                var (response1, stream1) = client.sendRequest(request.clone(), false).unwrap()
                stream1.sendData("hello", false).unwrap()
                var (_, stream2) = client.sendRequest(request, false).unwrap()
                stream2.reserveCapacity(DEFAULT_INITIAL_WINDOW_SIZE.toInt())
                stream1.sendData("world", true).unwrap()
                h2.drive(response1).unwrap()
                val stream21 = h2.drive(waitForCapacity(stream2, DEFAULT_INITIAL_WINDOW_SIZE.toInt()))
                drop(stream21)
                h2.unwrap()
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun newInitialWindowSizeCapacityNotAssignedToUnopenedStreams() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = Settings.default()
                settings.setMaxConcurrentStreams(1)
                settings.setInitialWindowSize(10)
                val settings1 = srv.assertClientHandshakeWithSettings(settings)
                assertDefaultSettings(settings1)
                srv.recvFrame(headers(1).request("POST", "https://www.example.com/"))
                srv.recvFrame(Data(1, "hello"))
                srv.sendFrame(settings().initialWindowSize(DEFAULT_INITIAL_WINDOW_SIZE))
                srv.recvFrame(settingsAck())
                srv.sendFrame(headers(1).response(200).eos())
                srv.recvFrame(Data(1, "world").eos())
                srv.recvFrame(headers(3).request("POST", "https://www.example.com/"))
                srv.sendFrame(windowUpdate(0, DEFAULT_INITIAL_WINDOW_SIZE + 10u))
                srv.recvFrame(reset(3).cancel())
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://www.example.com/")
                        .body(Unit)
                        .unwrap()
                var (response1, stream1) = client.sendRequest(request.clone(), false).unwrap()
                stream1.sendData("hello", false).unwrap()
                var (_, stream2) = client.sendRequest(request, false).unwrap()
                stream2.reserveCapacity(DEFAULT_INITIAL_WINDOW_SIZE.toInt())
                h2.drive(response1).unwrap()
                stream1.sendData("world", true).unwrap()
                val stream21 = h2.drive(waitForCapacity(stream2, DEFAULT_INITIAL_WINDOW_SIZE.toInt()))
                drop(stream21)
                h2.unwrap()
            }
        Join(mock, h21)
    }

    // ==== abusive window updates ====
    @kotlin.test.Test
    public fun tooManyWindowUpdateResetsCausesGoAway() {
        traceInit()
        var (io, client) = Mock.new()
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                for (s in (1 until 21).stepBy(2)) {
                    client.sendFrame(headers(s).request("GET", "https://example.com/").eos())
                    // send a bunch of bad window updates before any headers
                    client.sendFrame(windowUpdate(s, UInt.MAX_VALUE - 2u))
                    client.recvFrame(reset(s).flowControl())
                }
                client.sendFrame(headers(21).request("GET", "https://example.com/").eos())
                // send a bunch of bad window updates before any headers
                client.sendFrame(windowUpdate(21, UInt.MAX_VALUE - 2u))
                client.recvFrame(goAway(21).calm().data("too_many_internal_resets"))
            }
        val srv =
            run {
                val conn = io.github.kotlinmania.h2.server.Builder.new().maxLocalErrorResetStreams(10).handshake<Bytes>(io).unwrap()
                for (unused in (1 until 21).stepBy(2)) {
                    conn.next()!!.unwrap()
                }
                val err = conn.next()!!.unwrapErr()
                check(err.isGoAway())
                check(err.isLibrary())
                check(err.reason() == Reason.ENHANCE_YOUR_CALM)
            }
        Join(srv, client1)
    }

    @kotlin.test.Test
    public fun goawayIgnoresDataButReturnsConnectionCapacity() {
        traceInit()
        for (padded in booleanArrayOf(false, true)) {
            var (io, client) = Mock.new()
            // Test both with and without padding
            val data =
                if (padded) {
                    val frame = Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)
                    frame.set(0, 5u.toUByte())
                    // 5 bytes of padding
                    frame
                } else {
                    Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)
                }
            val client1 =
                run {
                    client.assertServerHandshake()
                    client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
                    // Receive GOAWAY(MAX) + PING from graceful shutdown.
                    client.recvFrame(goAway(2147483647))
                    client.recvFrame(ping(Ping.SHUTDOWN))
                    client.recvFrame(headers(1).response(200).eos())
                    // Stream 3 arrives "in flight" before client processes GOAWAY.
                    client.sendFrame(headers(3).request("POST", "https://example.com/"))
                    // Complete the graceful shutdown handshake.
                    client.sendFrame(ping(Ping.SHUTDOWN).pong())
                    // Final GOAWAY(3): streams 1 and 3 are accepted, everything above is rejected.
                    client.recvFrame(goAway(3))
                    // Stream 5 is above lastStreamId=3; DATA will be ignored,
                    // but connection window must still be replenished.
                    client.sendFrame(headers(5).request("POST", "https://example.com/"))
                    client.sendFrame(
                        if (padded) {
                            Data(5, data).padded()
                        } else {
                            Data(5, data)
                        },
                    )
                    client.sendFrame(
                        if (padded) {
                            Data(5, data).padded()
                        } else {
                            Data(5, data)
                        },
                    )
                    client.recvFrame(windowUpdate(0, 16384u * 2u))
                    client.sendFrame(Data(3, "").eos())
                    client.recvFrame(headers(3).response(200).eos())
                    client.recvEof()
                }
            val srv2 =
                run {
                    val srv = io.github.kotlinmania.h2.h2tests.tests.clientrequest.handshake(io)
                    var (req, stream) = srv.next()!!.unwrap()
                    srv.gracefulShutdown()
                    val rsp =
                        Response
                            .builder()
                            .status(200)
                            .body(Unit)
                            .unwrap()
                    stream.sendResponse(rsp, true).unwrap()
                    var (req1, stream1) = srv.next()!!.unwrap()
                    val body = req1.intoParts().second
                    val body1 =
                        run {
                            val buf = concat(body).unwrap()
                            check(buf.isEmpty())
                            val rsp1 =
                                Response
                                    .builder()
                                    .status(200)
                                    .body(Unit)
                                    .unwrap()
                            stream1.sendResponse(rsp1, true).unwrap()
                        }
                    var srv1 =
                        Box.pin(run {
                            check(srv.next() == null) { "unexpected stream after GOAWAY" }
                        })
                    srv1.drive(body1)
                    srv1
                }
            Join(client1, srv2)
        }
    }

    /**
     * When the library sends RST_STREAM (e.g., due to a WINDOW_UPDATE
     * overflow), `pollCapacity` and `pollReset` must be notified.
     * Regression test for https://github.com/hyperium/h2/pull/897
     */
    @kotlin.test.Test
    public fun pollCapacityWokenOnLibraryReset() {
        traceInit()
        for (pollingCapacity in booleanArrayOf(true, false)) {
            var (io, srv) = Mock.new()
            val (clientDoneTx, clientDoneRx) = io.github.kotlinmania.futures.channel.oneshot.channel<Unit>()
            val srv1 =
                run {
                    val settings = srv.assertClientHandshake()
                    assertDefaultSettings(settings)
                    srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                    // 2. Receive the 65535-byte initial window (4 DATA frames at default MAX_FRAME_SIZE).
                    srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                    srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                    srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                    srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16383, PrimitiveLayouts.U8)))
                    // 3. Grow stream window to 2^31-1, to set up for overflow later.
                    srv.sendFrame(windowUpdate(0, 65535u))
                    srv.sendFrame(windowUpdate(1, 2147483647u))
                    // 5. Receive the next 65535 bytes (connection-limited).
                    srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                    srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                    srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                    srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16383, PrimitiveLayouts.U8)))
                    // 6. Overflow: stream window 2147418112 + 65536 = 2^31 > 2^31-1.
                    srv.sendFrame(windowUpdate(1, 65536u))
                    // 8. Receive the RST_STREAM(FLOW_CONTROL_ERROR) sent by the library.
                    srv.recvFrame(reset(1).flowControl())
                    // Wait for the client to finish. Otherwise Recv.recvEof hides
                    // the missing waker.
                }
            val client1 =
                run {
                    var (client, conn) = handshake(io)
                    io.github.kotlinmania.tokio.spawn(run {
                        // Separate task so the polled method won't resolve unless notifySend wakes it.
                    })
                    val request =
                        Request
                            .builder()
                            .method(Method.POST)
                            .uri("https://example.com/")
                            .body(Unit)
                            .unwrap()
                    var (resp, stream) = client.sendRequest(request, false).unwrap()
                    // 1. Exhaust the initial 65535-byte window.
                    stream.reserveCapacity(65535)
                    val cap = pollFn({ cx -> stream.pollCapacity(cx) }).unwrap().unwrap()
                    check(cap == 65535)
                    stream.sendData(Vec.fromElem(0u.toUByte(), (cap).toInt(), PrimitiveLayouts.U8).into(), false).unwrap()
                    // 4. pollCapacity blocks until 3. replenishes windows, then send again.
                    stream.reserveCapacity(65535)
                    val cap1 = pollFn({ cx -> stream.pollCapacity(cx) }).unwrap().unwrap()
                    check(cap1 == 65535)
                    stream.sendData(Vec.fromElem(0u.toUByte(), (cap1).toInt(), PrimitiveLayouts.U8).into(), false).unwrap()
                    // 7. The polled method must be woken by the reset from 6.
                    if (pollingCapacity) {
                        stream.reserveCapacity(65535)
                        val result = timeout(Duration.fromSecs(1uL), pollFn({ cx -> stream.pollCapacity(cx) }).wakened()).expect("poll_capacity was not woken")
                        check(result == null)
                    } else {
                        val reason = timeout(Duration.fromSecs(1uL), pollFn({ cx -> stream.pollReset(cx) }).wakened()).expect("poll_reset was not woken").unwrap()
                        check(reason == Reason.FLOW_CONTROL_ERROR)
                    }
                    clientDoneTx.send(Unit)
                }
            Join(srv1, client1)
        }
    }

    /**
     * A WINDOW_UPDATE followed by a SETTINGS decrease can cancel each other out, resulting
     * in zero capacity. `pollCapacity` must return `Pending` (not `Ready(Ok(0))`) in that case.
     */
    @kotlin.test.Test
    public fun pollCapacityWindowUpdateSettingsRace() {
        traceInit()
        var (io, srv) = Mock.new()
        val settings = Settings.default()
        settings.setInitialWindowSize(0)
        val srv1 =
            run {
                val settings1 = srv.assertClientHandshakeWithSettings(settings)
                assertDefaultSettings(settings1)
                srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                idleMs(50uL)
                // Give stream capacity then immediately take it back
                srv.sendFrame(windowUpdate(1, 1024u))
                srv.sendFrame(settings().initialWindowSize(0u))
                srv.recvFrame(settingsAck())
                // Now give real, usable capacity
                srv.sendFrame(windowUpdate(0, 11u))
                srv.sendFrame(windowUpdate(1, 11u))
                srv.recvFrame(Data(1, "hello world").eos())
                srv.sendFrame(headers(1).response(200).eos())
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                stream.reserveCapacity(11)
                // `waitForCapacity` panics if `pollCapacity` ever returns `Ok(0)`
                val stream1 = h2.drive(waitForCapacity(stream, 11))
                stream1.sendData("hello world", true).unwrap()
                val response1 = h2.drive(response).unwrap()
                check(response1.status() == StatusCode.OK)
                h2.unwrap()
            }
        Join(srv1, h21)
    }
}
