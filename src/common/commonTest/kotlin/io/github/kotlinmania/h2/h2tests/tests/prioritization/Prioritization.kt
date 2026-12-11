// port-lint: tests tests/prioritization.rs
package io.github.kotlinmania.h2.h2tests.tests.prioritization

import io.github.kotlinmania.client.handshake
import io.github.kotlinmania.frame.DEFAULT_INITIAL_WINDOW_SIZE
import io.github.kotlinmania.frame.DEFAULT_MAX_FRAME_SIZE
import io.github.kotlinmania.frame.WindowUpdate
import io.github.kotlinmania.futures.FutureExt
import io.github.kotlinmania.futures.StreamExt
import io.github.kotlinmania.futures.future.Join
import io.github.kotlinmania.futures.pinMut
import io.github.kotlinmania.futures.task.noopWaker
import io.github.kotlinmania.h2.frames.Data
import io.github.kotlinmania.h2.h2support.src.DEFAULT_WINDOW_SIZE
import io.github.kotlinmania.h2.h2support.src.assert.assertData
import io.github.kotlinmania.h2.h2support.src.assert.assertDefaultSettings
import io.github.kotlinmania.h2.h2support.src.assert.assertHeaders
import io.github.kotlinmania.h2.h2support.src.frames.Mock
import io.github.kotlinmania.h2.h2support.src.frames.eos
import io.github.kotlinmania.h2.h2support.src.frames.headers
import io.github.kotlinmania.h2.h2support.src.frames.maxConcurrentStreams
import io.github.kotlinmania.h2.h2support.src.frames.method
import io.github.kotlinmania.h2.h2support.src.frames.request
import io.github.kotlinmania.h2.h2support.src.frames.response
import io.github.kotlinmania.h2.h2support.src.frames.settings
import io.github.kotlinmania.h2.h2support.src.frames.settingsAck
import io.github.kotlinmania.h2.h2support.src.frames.status
import io.github.kotlinmania.h2.h2support.src.frames.windowUpdate
import io.github.kotlinmania.h2.h2support.src.futureext.join
import io.github.kotlinmania.h2.h2support.src.futureext.select
import io.github.kotlinmania.h2.h2support.src.traceInit
import io.github.kotlinmania.h2.h2support.src.util.waitForCapacity
import io.github.kotlinmania.h2.h2tests.tests.clientrequest.SETTINGS
import io.github.kotlinmania.h2.h2tests.tests.clientrequest.SETTINGS_ACK
import io.github.kotlinmania.h2support.prelude.*
import io.github.kotlinmania.http.request.builder
import io.github.kotlinmania.http.request.post
import io.github.kotlinmania.mockio.Builder
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.forget
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.sync.oneshot.channel
import io.github.kotlinmania.tokio.time.sleep

public class PrioritizationTests {
    @kotlin.test.Test
    public fun singleStreamSendLargeBody() {
        traceInit()
        val payload = Vec.fromElem(0, 1024)
        val mock =
            Builder
                .new()
                .handshake()
                .write(SETTINGS_ACK)
                .write(listOf(0, 0, 16, 1, 4, 0, 0, 0, 1, 131, 135, 65, 139, 157, 41, 172, 75, 143, 168, 233, 25, 151, 33, 233, 132))
                .write(listOf(0, 4, 0, 0, 1, 0, 0, 0, 1))
                .write((payload).asSlice())
                .read(listOf(0, 0, 1, 1, 5, 0, 0, 0, 1, 0x89))
                .build()
        var (client, h2) = handshake(mock)
        val waker = noopWaker()
        val cx = Context.fromWaker(waker)
        // Poll h2 once to get notifications
        while (true) {
            // Run the connection until all work is done, this handles processing
            // the handshake.
            if (!h2.pollUnpin(cx).isReady()) {
                break
            }
        }
        val request =
            Request
                .builder()
                .method(Method.POST)
                .uri("https://http2.akamai.com/")
                .body(Unit)
                .unwrap()
        var (response, stream) = client.sendRequest(request, false).unwrap()
        // Reserve capacity to send the payload
        stream.reserveCapacity(payload.len())
        // The capacity should be immediately allocated
        val stream1 = h2.drive(waitForCapacity(stream, payload.len()))
        // Send the data
        stream1.sendData(payload.into(), true).unwrap()
        // Get the response
        val resp = h2.run(response).unwrap()
        check(resp.status() == StatusCode.NO_CONTENT)
        h2.unwrap()
    }

    @kotlin.test.Test
    public fun multipleStreamsWithPayloadGreaterThanDefaultWindow() {
        traceInit()
        val payload = Vec.fromElem(0, (16384 * 5 - 1).toInt())
        val payloadClone = payload.clone()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://http2.akamai.com/"))
                srv.recvFrame(headers(3).request("POST", "https://http2.akamai.com/"))
                srv.recvFrame(headers(5).request("POST", "https://http2.akamai.com/"))
                srv.recvFrame(Data(1, ((payload).asSlice().subList(0, 16384))))
                srv.recvFrame(Data(1, ((payload).asSlice().subList(16384, (16384 * 2)))))
                srv.recvFrame(Data(1, ((payload).asSlice().subList((16384 * 2), (16384 * 3)))))
                srv.recvFrame(Data(1, ((payload).asSlice().subList((16384 * 3), (16384 * 4 - 1)))))
                srv.sendFrame(settings())
                srv.recvFrame(settingsAck())
                srv.sendFrame(headers(1).response(200).eos())
                srv.sendFrame(headers(3).response(200).eos())
                srv.sendFrame(headers(5).response(200).eos())
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val request1 = Request.post("https://http2.akamai.com/").body(Unit).unwrap()
                val request2 = Request.post("https://http2.akamai.com/").body(Unit).unwrap()
                val request3 = Request.post("https://http2.akamai.com/").body(Unit).unwrap()
                var (response1, stream1) = client.sendRequest(request1, false).unwrap()
                var (response2, stream2) = client.sendRequest(request2, false).unwrap()
                var (response3, stream3) = client.sendRequest(request3, false).unwrap()
                // The capacity should be immediately
                // allocated to default window size (smaller than payload)
                stream1.reserveCapacity(payloadClone.len())
                val stream11 = conn.drive(waitForCapacity(stream1, DEFAULT_WINDOW_SIZE))
                stream2.reserveCapacity(payloadClone.len())
                check(stream2.capacity() == 0)
                stream3.reserveCapacity(payloadClone.len())
                check(stream3.capacity() == 0)
                stream11.sendData(payloadClone.into(), true).unwrap()
                // hold onto streams so they don't close
                // stream1 doesn't close because response1 is used
                conn.drive(response1).expect("response")
                conn.expect("client")
            }
        join(srv1, client1)
    }

    @kotlin.test.Test
    public fun singleStreamSendExtraLargeBodyMultiFramesOneBuffer() {
        traceInit()
        val payload = Vec.fromElem(0, 32768)
        val mock =
            Builder
                .new()
                .handshake()
                .write(SETTINGS_ACK)
                .write(listOf(0, 0, 16, 1, 4, 0, 0, 0, 1, 131, 135, 65, 139, 157, 41, 172, 75, 143, 168, 233, 25, 151, 33, 233, 132))
                .write(listOf(0, 64, 0, 0, 0, 0, 0, 0, 1))
                .write(((payload).asSlice().subList(0, 16384)))
                .write(listOf(0, 64, 0, 0, 1, 0, 0, 0, 1))
                .write(((payload).asSlice().subList(16384, (payload).len())))
                .read(listOf(0, 0, 1, 1, 5, 0, 0, 0, 1, 0x89))
                .build()
        var (client, h2) = handshake(mock)
        val waker = noopWaker()
        val cx = Context.fromWaker(waker)
        // Poll h2 once to get notifications
        while (true) {
            // Run the connection until all work is done, this handles processing
            // the handshake.
            if (!h2.pollUnpin(cx).isReady()) {
                break
            }
        }
        val request =
            Request
                .builder()
                .method(Method.POST)
                .uri("https://http2.akamai.com/")
                .body(Unit)
                .unwrap()
        var (response, stream) = client.sendRequest(request, false).unwrap()
        stream.reserveCapacity(payload.len())
        // The capacity should be immediately allocated
        val stream1 = h2.drive(waitForCapacity(stream, payload.len()))
        // Send the data
        stream1.sendData(payload.into(), true).unwrap()
        // Get the response
        val resp = h2.run(response).unwrap()
        check(resp.status() == StatusCode.NO_CONTENT)
        h2.unwrap()
    }

    @kotlin.test.Test
    public fun singleStreamSendBodyGreaterThanDefaultWindow() {
        traceInit()
        val payload = Vec.fromElem(0, (16384 * 5 - 1).toInt())
        val mock =
            Builder
                .new()
                .handshake()
                .write(SETTINGS_ACK)
                .write(listOf(0, 0, 16, 1, 4, 0, 0, 0, 1, 131, 135, 65, 139, 157, 41, 172, 75, 143, 168, 233, 25, 151, 33, 233, 132))
                .write(listOf(0, 64, 0, 0, 0, 0, 0, 0, 1))
                .write(((payload).asSlice().subList(0, 16384)))
                .write(listOf(0, 64, 0, 0, 0, 0, 0, 0, 1))
                .write(((payload).asSlice().subList(16384, (16384 * 2))))
                .write(listOf(0, 64, 0, 0, 0, 0, 0, 0, 1))
                .write(((payload).asSlice().subList((16384 * 2), (16384 * 3))))
                .write(listOf(0, 63, 255, 0, 0, 0, 0, 0, 1))
                .write(((payload).asSlice().subList((16384 * 3), (16384 * 4 - 1))))
                .read(listOf(0, 0, 4, 8, 0, 0, 0, 0, 0, 0, 0, 64, 0))
                .read(listOf(0, 0, 4, 8, 0, 0, 0, 0, 1, 0, 0, 64, 0))
                .write(listOf(0, 64, 0, 0, 1, 0, 0, 0, 1))
                .write(((payload).asSlice().subList((16384 * 4 - 1), (16384 * 5 - 1))))
                .read(listOf(0, 0, 1, 1, 5, 0, 0, 0, 1, 0x89))
                .build()
        var (client, h2) = handshake(mock)
        val waker = noopWaker()
        val cx = Context.fromWaker(waker)
        // Poll h2 once to get notifications
        while (true) {
            // Run the connection until all work is done, this handles processing
            // the handshake.
            if (!h2.pollUnpin(cx).isReady()) {
                break
            }
        }
        val request =
            Request
                .builder()
                .method(Method.POST)
                .uri("https://http2.akamai.com/")
                .body(Unit)
                .unwrap()
        var (response, stream) = client.sendRequest(request, false).unwrap()
        // Flush request head
        while (true) {
            // Run the connection until all work is done, this handles processing
            // the handshake.
            if (!h2.pollUnpin(cx).isReady()) {
                break
            }
        }
        // Send the data
        stream.sendData(payload.into(), true).unwrap()
        // Get the response
        val resp = h2.run(response).unwrap()
        check(resp.status() == StatusCode.NO_CONTENT)
        h2.unwrap()
    }

    @kotlin.test.Test
    public fun singleStreamSendExtraLargeBodyMultiFramesMultiBuffer() {
        traceInit()
        val payload = Vec.fromElem(0, 32768)
        val mock =
            Builder
                .new()
                .write("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".encodeToByteArray())
                .write(SETTINGS)
                .read(SETTINGS)
                .wait(Duration.fromMillis(10uL))
                .write(listOf(0, 0, 16, 1, 4, 0, 0, 0, 1, 131, 135, 65, 139, 157, 41, 172, 75, 143, 168, 233, 25, 151, 33, 233, 132))
                .write(SETTINGS_ACK)
                .read(SETTINGS_ACK)
                .write(listOf(0, 64, 0, 0, 0, 0, 0, 0, 1))
                .write(((payload).asSlice().subList(0, 16384)))
                .wait(Duration.fromMillis(10uL))
                .write(listOf(0, 64, 0, 0, 1, 0, 0, 0, 1))
                .write(((payload).asSlice().subList(16384, (payload).len())))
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
        stream.reserveCapacity(payload.len())
        // The capacity should be immediately allocated
        val stream1 = h2.drive(waitForCapacity(stream, payload.len()))
        // Send the data
        stream1.sendData(payload.into(), true).unwrap()
        // Get the response
        val resp = h2.run(response).unwrap()
        check(resp.status() == StatusCode.NO_CONTENT)
        h2.unwrap()
    }

    @kotlin.test.Test
    public fun sendDataReceiveWindowUpdate() {
        traceInit()
        var (m, mock) = Mock.new()
        val h21 =
            run {
                var (client, h2) = handshake(m)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                // Send request
                var (response, stream) = client.sendRequest(request, false).unwrap()
                // Send data frame
                stream.sendData("hello", false).unwrap()
                stream.reserveCapacity(DEFAULT_INITIAL_WINDOW_SIZE.toInt())
                // Wait for capacity
                val stream1 = h2.drive(waitForCapacity(stream, DEFAULT_INITIAL_WINDOW_SIZE.toInt()))
                val payload = Vec.fromElem(0, DEFAULT_INITIAL_WINDOW_SIZE.toInt())
                stream1.sendData(payload.into(), true).unwrap()
                // keep `stream` from being dropped in order to prevent
                // it from sending an RST_STREAM frame.
                forget(stream1)
                h2.unwrap()
            }
        val mock1 =
            run {
                mock.assertClientHandshake()
                val frame = mock.next()!!
                val request1 = assertHeaders(frame.unwrap())
                check(!request1.isEndStream())
                val frame1 = mock.next()!!
                val data = assertData(frame1.unwrap())
                // Update the windows
                val len = data.payload().len()
                val f = WindowUpdate.new(StreamId.zero(), (len.toUInt()).toInt())
                mock.send(f.into()).unwrap()
                val f1 = WindowUpdate.new(data.streamId(), (len.toUInt()).toInt())
                mock.send(f1.into()).unwrap()
                for (unused in 0 until 3) {
                    val frame2 = mock.next()!!
                    val data1 = assertData(frame2.unwrap())
                    check(data1.payload().len() == DEFAULT_MAX_FRAME_SIZE.toInt())
                }
                val frame3 = mock.next()!!
                val data2 = assertData(frame3.unwrap())
                check(data2.payload().len() == (DEFAULT_MAX_FRAME_SIZE - 1).toInt())
            }
        Join(mock1, h21)
    }

    @kotlin.test.Test
    public fun streamCountOverMaxStreamLimitDoesNotStarveCapacity() {
        fun request(): Request<Unit> =
            Request
                .builder()
                .method(Method.POST)
                .uri("http://example.com/")
                .body(Unit)
                .unwrap()
        traceInit()
        var (io, srv) = Mock.new()
        val (tx, rx) = channel()
        val srv1 =
            run {
                srv.assertClientHandshakeWithSettings(settings().maxConcurrentStreams(1u))
                srv.recvFrame(headers(1).request("POST", "http://example.com/"))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16383, PrimitiveLayouts.U8)).eos())
                srv.sendFrame(headers(1).response(200).eos())
                // All of these connection capacities should be assigned to stream 3
                srv.sendFrame(windowUpdate(0, 16384u))
                srv.sendFrame(windowUpdate(0, 16384u))
                srv.sendFrame(windowUpdate(0, 16384u))
                srv.sendFrame(windowUpdate(0, 16383u))
                // StreamId(3) should be able to send all of its request with the conn capacity
                srv.recvFrame(headers(3).request("POST", "http://example.com/"))
                srv.recvFrame(Data(3, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(3, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(3, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(Data(3, Vec.fromElem(0u.toUByte(), 16383, PrimitiveLayouts.U8)).eos())
                srv.sendFrame(headers(3).response(200).eos())
                // Then all the future stream is guaranteed to be send-able by induction
                tx.send(Unit).unwrap()
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.Builder.new().handshake<Bytes>(io).expect("handshake")
                var (req1, send1) = client.sendRequest(request(), false).unwrap()
                var (req2, send2) = client.sendRequest(request(), false).unwrap()
                // Use up the connection window.
                send1.sendData(Vec.fromElem(0, 65535).into(), true).unwrap()
                // Queue up for more connection window.
                send2.sendData(Vec.fromElem(0, 65535).into(), true).unwrap()
                // Queue up more pending open streams
                for (unused in 0 until 5) {
                    var (_, send) = client.sendRequest(request(), false).unwrap()
                    send.sendData(Vec.fromElem(0, 65535).into(), true).unwrap()
                }
                val response = conn.drive(req1).unwrap()
                check(response.status() == StatusCode.OK)
                val response1 = conn.drive(req2).unwrap()
                check(response1.status() == StatusCode.OK)
            }
        val task = Join(srv1, client1)
        pinMut(task)
        val t = sleep(Duration.fromSecs(5uL)).map({ error("time out") })
        pinMut(t)
        select(task, t)
    }
}
