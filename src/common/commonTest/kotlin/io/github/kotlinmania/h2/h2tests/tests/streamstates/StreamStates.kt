// port-lint: tests tests/stream_states.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2.h2tests.tests.streamstates

import io.github.kotlinmania.client.handshake
import io.github.kotlinmania.frame.DEFAULT_INITIAL_WINDOW_SIZE
import io.github.kotlinmania.frame.Headers
import io.github.kotlinmania.futures.FutureExt
import io.github.kotlinmania.futures.StreamExt
import io.github.kotlinmania.futures.TryStreamExt
import io.github.kotlinmania.futures.future.Join
import io.github.kotlinmania.futures.future.lazy
import io.github.kotlinmania.h2.Reason
import io.github.kotlinmania.h2.frames.Data
import io.github.kotlinmania.h2.h2support.src.assert.assertDefaultSettings
import io.github.kotlinmania.h2.h2support.src.frames.Mock
import io.github.kotlinmania.h2.h2support.src.frames.calm
import io.github.kotlinmania.h2.h2support.src.frames.cancel
import io.github.kotlinmania.h2.h2support.src.frames.data
import io.github.kotlinmania.h2.h2support.src.frames.eos
import io.github.kotlinmania.h2.h2support.src.frames.field
import io.github.kotlinmania.h2.h2support.src.frames.flowControl
import io.github.kotlinmania.h2.h2support.src.frames.frameSize
import io.github.kotlinmania.h2.h2support.src.frames.headers
import io.github.kotlinmania.h2.h2support.src.frames.intoParts
import io.github.kotlinmania.h2.h2support.src.frames.maxConcurrentStreams
import io.github.kotlinmania.h2.h2support.src.frames.maxFrameSize
import io.github.kotlinmania.h2.h2support.src.frames.method
import io.github.kotlinmania.h2.h2support.src.frames.noError
import io.github.kotlinmania.h2.h2support.src.frames.padded
import io.github.kotlinmania.h2.h2support.src.frames.protocolError
import io.github.kotlinmania.h2.h2support.src.frames.pushPromise
import io.github.kotlinmania.h2.h2support.src.frames.reason
import io.github.kotlinmania.h2.h2support.src.frames.request
import io.github.kotlinmania.h2.h2support.src.frames.reset
import io.github.kotlinmania.h2.h2support.src.frames.response
import io.github.kotlinmania.h2.h2support.src.frames.settings
import io.github.kotlinmania.h2.h2support.src.frames.status
import io.github.kotlinmania.h2.h2support.src.frames.streamClosed
import io.github.kotlinmania.h2.h2support.src.frames.windowUpdate
import io.github.kotlinmania.h2.h2support.src.futureext.join
import io.github.kotlinmania.h2.h2support.src.futureext.join3
import io.github.kotlinmania.h2.h2support.src.futureext.tryJoin
import io.github.kotlinmania.h2.h2support.src.mock.idleMs
import io.github.kotlinmania.h2.h2support.src.raw.push
import io.github.kotlinmania.h2.h2support.src.traceInit
import io.github.kotlinmania.h2.h2support.src.util.concat
import io.github.kotlinmania.h2.h2support.src.util.waitForCapacity
import io.github.kotlinmania.h2.h2support.src.util.yieldOnce
import io.github.kotlinmania.h2.h2tests.tests.clientrequest.SETTINGS_ACK
import io.github.kotlinmania.h2.h2tests.tests.goaway.goAway
import io.github.kotlinmania.h2.util.ByteStr
import io.github.kotlinmania.h2support.prelude.*
import io.github.kotlinmania.http.request.builder
import io.github.kotlinmania.http.request.get
import io.github.kotlinmania.mockio.Builder
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.spawn
import io.github.kotlinmania.tokio.sync.oneshot.channel
import io.github.kotlinmania.tokio.task.yieldNow
import io.github.kotlinmania.tokio.time.sleep
import io.github.kotlinmania.tokio.time.timeout
import io.github.kotlinmania.tracing.info

internal fun assertRecvEndStreamSurvivesReset(resetReason: Reason) {
    traceInit()
    var (io, srv) = Mock.new()
    val srv1 =
        run {
            val settings = srv.assertClientHandshake()
            assertDefaultSettings(settings)
            srv.recvFrame(headers(1).request("POST", "https://example.com/"))
            srv.sendFrame(headers(1).response(200).eos())
            srv.sendFrame(reset(1).reason(resetReason))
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
            var (response, sendStream) = client.sendRequest(request, false).unwrap()
            // Process the reset before polling the response future.
            val reason = conn.drive(pollFn({ cx -> sendStream.pollReset(cx) })).unwrap()
            check(reason == resetReason)
            val response1 = response.unwrap()
            check(response1.body().isEndStream())
            val body = response1.intoBody()
            check(body.data() == null)
            check(body.trailers().unwrap() == null)
        }
    Join(srv1, client1)
}

public class StreamStatesTests {
    @kotlin.test.Test
    public fun sendRecvHeadersOnly() {
        traceInit()
        val mock =
            Builder
                .new()
                .handshake()
                .write(listOf(0, 0, 0x10, 1, 5, 0, 0, 0, 1, 0x82, 0x87, 0x41, 0x8B, 0x9D, 0x29, 0xAC, 0x4B, 0x8F, 0xA8, 0xE9, 0x19, 0x97, 0x21, 0xE9, 0x84))
                .write(SETTINGS_ACK)
                .read(listOf(0, 0, 1, 1, 5, 0, 0, 0, 1, 0x89))
                .build()
        var (client, h2) = handshake(mock)
        // Send the request
        val request =
            Request
                .builder()
                .uri("https://http2.akamai.com/")
                .body(Unit)
                .unwrap()
        info("sending request")
        val (response, _) = client.sendRequest(request, true).unwrap()
        val resp = h2.run(response).unwrap()
        check(resp.status() == StatusCode.NO_CONTENT)
        h2.unwrap()
    }

    @kotlin.test.Test
    public fun sendRecvData() {
        traceInit()
        val mock =
            Builder
                .new()
                .handshake()
                .write(listOf(0, 0, 16, 1, 4, 0, 0, 0, 1, 131, 135, 65, 139, 157, 41, 172, 75, 143, 168, 233, 25, 151, 33, 233, 132))
                .write(SETTINGS_ACK)
                .write(listOf(0, 0, 5, 0, 1, 0, 0, 0, 1, 104, 101, 108, 108, 111))
                .read(listOf(0, 0, 1, 1, 4, 0, 0, 0, 1, 136, 0, 0, 5, 0, 1, 0, 0, 0, 1, 119, 111, 114, 108, 100))
                .build()
        var (client, h2) = io.github.kotlinmania.client.Builder.new().handshake(mock).unwrap()
        val request =
            Request
                .builder()
                .method(Method.POST)
                .uri("https://http2.akamai.com/")
                .body(Unit)
                .unwrap()
        info("sending request")
        var (response, stream) = client.sendRequest(request, false).unwrap()
        // Reserve send capacity
        stream.reserveCapacity(5)
        val stream1 = h2.drive(waitForCapacity(stream, 5))
        // Send the data
        stream1.sendData("hello", true).unwrap()
        // Get the response
        val resp = h2.run(response).unwrap()
        check(resp.status() == StatusCode.OK)
        // Take the body
        val (_, body) = resp.intoParts()
        // Wait for all the data frames to be received
        val bytes = h2.run(body.tryCollect()).unwrap()
        // One byte chunk
        check(1 == bytes.len())
        check(bytes[0] == "world".encodeToByteArray())
        // The H2 connection is closed
        h2.unwrap()
    }

    @kotlin.test.Test
    public fun recvIgnoresEmptyDataWithoutEndStream() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                for (unused in 0 until 51) {
                    srv.sendFrame(Data(1, ""))
                }
                for (unused1 in 0 until 50) {
                    srv.sendFrame(Data(1, listOf(1u.toUByte(), 0u.toUByte())).padded())
                }
                srv.sendFrame(Data(1, "hello").eos())
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val response = client.sendRequest(request, true).unwrap().first
                val response1 = h2.run(response).unwrap()
                val chunks = h2.run(response1.intoBody().tryCollect()).unwrap()
                check(chunks == Vec.from(listOf(Bytes.fromStatic("hello".encodeToByteArray().map { it.toUByte() }))))
                drop(client)
                h2.unwrap()
            }
        join(mock, h21)
    }

    @kotlin.test.Test
    public fun allowNonconsecutiveEmptyFramesFromGcp() {
        val CYCLES: Int = 192
        val BODY_CHUNK: UByteArray = UByteArray(300) { 120u.toUByte() }
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                for (unused in 0 until CYCLES) {
                    srv.sendFrame(Data(1, BODY_CHUNK.asList()))
                    srv.sendFrame(Data(1, listOf(1u.toUByte(), 0u.toUByte())).padded())
                }
                srv.sendFrame(Data(1, "done").eos())
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val response = client.sendRequest(request, true).unwrap().first
                val response1 = h2.run(response).unwrap()
                val chunks = h2.run(response1.intoBody().tryCollect()).unwrap()
                val expected = BODY_CHUNK.repeat(CYCLES)
                expected.extendFromSlice("done".encodeToByteArray())
                check(chunks.concat() == expected)
                drop(client)
                h2.unwrap()
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun tooManyEmptyDataFramesSendsGoaway() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                for (unused in 0 until 102) {
                    srv.sendFrame(Data(1, ""))
                }
                srv.recvFrame(goAway(0).calm().data("too_many_data_frames"))
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val response = client.sendRequest(request, true).unwrap().first
                val response1 = h2.drive(response).unwrap()
                response1.intoBody()
                val err = h2.unwrapErr()
                check(err.reason() == Reason.ENHANCE_YOUR_CALM)
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun tooManyPaddedEmptyDataFramesSendsGoaway() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                for (unused in 0 until 102) {
                    srv.sendFrame(Data(1, listOf(1u.toUByte(), 0u.toUByte())).padded())
                }
                srv.recvFrame(goAway(0).calm().data("too_many_data_frames"))
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val response = client.sendRequest(request, true).unwrap().first
                val response1 = h2.drive(response).unwrap()
                response1.intoBody()
                val err = h2.unwrapErr()
                check(err.reason() == Reason.ENHANCE_YOUR_CALM)
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun tooManySmallDataFramesSendsGoaway() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200))
                for (unused in 0 until 50) {
                    srv.sendFrame(Data(1, "a"))
                }
                // A good-sized frame replenishes some of the budget.
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 2048, PrimitiveLayouts.U8)))
                // One-byte frames still impose almost all of the overhead of an empty
                // frame. Even after replenishment, the 101st frame exhausts the
                // bounded budget.
                for (unused1 in 0 until 101) {
                    srv.sendFrame(Data(1, "a"))
                }
                srv.recvFrame(goAway(0).calm().data("too_many_data_frames"))
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val response = client.sendRequest(request, true).unwrap().first
                val response1 = h2.drive(response).unwrap()
                response1.intoBody()
                val err = h2.unwrapErr()
                check(err.reason() == Reason.ENHANCE_YOUR_CALM)
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun manySmallFinalDataFramesDoNotExhaustBudget() {
        val NUM_STREAMS: UInt = 200u
        traceInit()
        var (io, srv) = Mock.new()
        val (doneTx, doneRx) = channel()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                for (i in 0u until NUM_STREAMS) {
                    val streamId = 1u + i * 2u
                    srv.recvFrame(headers(streamId).request("GET", "https://http2.akamai.com/").eos())
                }
                for (i1 in 0u until NUM_STREAMS) {
                    val streamId1 = 1u + i1 * 2u
                    srv.sendFrame(headers(streamId1).response(200))
                    srv.sendFrame(Data(streamId1, "a").eos())
                }
                doneRx.unwrap()
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val requests =
                    run {
                        val responses = Vec.new()
                        for (unused in 0u until NUM_STREAMS) {
                            pollFn({ cx -> client.pollReady(cx) }).unwrap()
                            val request =
                                Request
                                    .builder()
                                    .uri("https://http2.akamai.com/")
                                    .body(Unit)
                                    .unwrap()
                            responses.push(client.sendRequest(request, true).unwrap().first)
                        }
                        // Wait for every response without polling any response body. This
                        // ensures all final DATA frames can be buffered concurrently.
                        val received = Vec.new()
                        for (response in responses) {
                            received.push(response.unwrap())
                        }
                        check(received.len() == NUM_STREAMS.toInt())
                        doneTx.send(Unit).unwrap()
                    }
                spawn(requests)
                h2.unwrap()
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun droppingBufferedDataFramesReleasesBudget() {
        val NUM_STREAMS: UInt = 200u
        traceInit()
        var (io, srv) = Mock.new()
        val (doneTx, doneRx) = channel()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                for (i in 0u until NUM_STREAMS) {
                    val streamId = 1u + i * 2u
                    srv.recvFrame(headers(streamId).request("GET", "https://http2.akamai.com/").eos())
                    srv.sendFrame(headers(streamId).response(409))
                    srv.sendFrame(Data(streamId, "a"))
                    srv.sendFrame(Data(streamId, "b").eos())
                }
                doneRx.unwrap()
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val requests =
                    run {
                        for (unused in 0u until NUM_STREAMS) {
                            pollFn({ cx -> client.pollReady(cx) }).unwrap()
                            val request =
                                Request
                                    .builder()
                                    .uri("https://http2.akamai.com/")
                                    .body(Unit)
                                    .unwrap()
                            val response = client.sendRequest(request, true).unwrap().first.unwrap()
                            check(response.status() == StatusCode.CONFLICT)
                            val body = response.intoBody()
                            while (body.flowControl().usedCapacity() < 2) {
                                yieldNow()
                            }
                            drop(body)
                        }
                        doneTx.send(Unit).unwrap()
                    }
                spawn(requests)
                h2.unwrap()
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun sendHeadersRecvDataSingleFrame() {
        traceInit()
        val mock =
            Builder
                .new()
                .handshake()
                .write(listOf(0, 0, 16, 1, 5, 0, 0, 0, 1, 130, 135, 65, 139, 157, 41, 172, 75, 143, 168, 233, 25, 151, 33, 233, 132))
                .write(SETTINGS_ACK)
                .read(listOf(0, 0, 1, 1, 4, 0, 0, 0, 1, 136, 0, 0, 5, 0, 0, 0, 0, 0, 1, 104, 101, 108, 108, 111, 0, 0, 5, 0, 1, 0, 0, 0, 1, 119, 111, 114, 108, 100))
                .build()
        var (client, h2) = handshake(mock)
        // Send the request
        val request =
            Request
                .builder()
                .uri("https://http2.akamai.com/")
                .body(Unit)
                .unwrap()
        info("sending request")
        val (response, _) = client.sendRequest(request, true).unwrap()
        val resp = h2.run(response).unwrap()
        check(resp.status() == StatusCode.OK)
        // Take the body
        val (_, body) = resp.intoParts()
        // Wait for all the data frames to be received
        val bytes = h2.run(body.tryCollect()).unwrap()
        // Two data frames
        check(2 == bytes.len())
        check(bytes[0] == "hello".encodeToByteArray())
        check(bytes[1] == "world".encodeToByteArray())
        // The H2 connection is closed
        h2.unwrap()
    }

    @kotlin.test.Test
    public fun closedStreamsAreReleased() {
        traceInit()
        var (io, srv) = Mock.new()
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request = Request.get("https://example.com/").body(Unit).unwrap()
                // Send request
                val (response, _) = client.sendRequest(request, true).unwrap()
                val response1 = h2.drive(response).unwrap()
                check(response1.status() == StatusCode.NO_CONTENT)
                // There are no active streams
                check(0 == client.numActiveStreams())
                // The response contains a handle for the body. This keeps the
                // stream wired.
                check(1 == client.numWiredStreams())
                val (_, body) = response1.intoParts()
                check(body.isEndStream())
                drop(body)
                // The stream state is now free
                check(0 == client.numWiredStreams())
            }
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(204).eos())
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun resetStreamsDontGrowMemoryContinuously() {
        val N: UInt = 50u
        val MAX: Int = 20
        // h2Support.traceInit();
        var (io, client) = Mock.new()
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                for (n in (1u until (N * 2u)).stepBy(2)) {
                    client.sendFrame(headers(n).request("GET", "https://a.b/").eos())
                    client.sendFrame(reset(n).protocolError())
                }
                timeout(Duration.fromSecs(1uL), client.recvFrame(goAway((MAX * 2 + 1).toUInt()).data("too_many_resets").calm())).expect("client goaway")
            }
        val srv1 =
            run {
                val srv = io.github.kotlinmania.h2.server.Builder.new().maxPendingAcceptResetStreams(MAX).handshake<Bytes>(io).expect("handshake")
                pollFn({ cx -> srv.pollClosed(cx) }).expectErr("server should error")
                // specifically, not 50;
                check(21 == srv.numWiredStreams())
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun goAwayWithPendingAccepting() {
        // h2Support.traceInit();
        var (io, client) = Mock.new()
        val (sentGoAwayTx, sentGoAwayRx) = channel()
        val (recvGoAwayTx, recvGoAwayRx) = channel()
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                client.sendFrame(headers(1).request("GET", "https://baguette/").eos())
                client.sendFrame(headers(3).request("GET", "https://campagne/").eos())
                client.sendFrame(goAway(1).protocolError())
                sentGoAwayTx.send(Unit).unwrap()
                recvGoAwayRx.unwrap()
            }
        val srv1 =
            run {
                val srv = io.github.kotlinmania.h2.server.Builder.new().maxPendingAcceptResetStreams(1).handshake<Bytes>(io).expect("handshake")
                val (req1, sendResponse1) = srv.accept().unwrap().unwrap()
                pollFn({ cx -> srv.pollClosed(cx) }).drive(sentGoAwayRx).unwrap()
                val (req2, sendResponse2) = srv.accept().unwrap().unwrap()
                recvGoAwayTx.send(Unit).unwrap()
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun pendingAcceptResetStreamsDecrementToo() {
        // If it didn't decrement internally, this would eventually get
        // the count over MAX.
        val M: Int = 2
        val N: Int = 5
        val MAX: Int = 6
        traceInit()
        var (io, client) = Mock.new()
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                var id = 1
                for (unused in 0 until M) {
                    for (unused1 in 0 until N) {
                        client.sendFrame(headers(id).request("GET", "https://a.b/").eos())
                        client.sendFrame(reset(id).protocolError())
                        id += 2
                    }
                    sleep(Duration.fromMillis(50uL))
                }
            }
        val srv1 =
            run {
                val srv = io.github.kotlinmania.h2.server.Builder.new().maxPendingAcceptResetStreams(MAX).handshake<Bytes>(io).expect("handshake")
                while (true) {
                    val matchVal = srv.accept()
                    if (matchVal !is Result.Ok) break
                }
                pollFn({ cx -> srv.pollClosed(cx) }).expect("server")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun errorsIfRecvFrameExceedsMaxFrameSize() {
        traceInit()
        var (io, srv) = Mock.new()
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val req =
                    run {
                        val resp = (client.get("https://example.com/") ?: error("response"))
                        check(resp.status() == StatusCode.OK)
                        val body = resp.intoParts().second
                        val res = concat(body)
                        val err = res.unwrapErr()
                        check(err.toString() == "connection error detected: frame with invalid size")
                    }
                // client should see a conn error
                val conn =
                    run {
                        val err1 = h2.unwrapErr()
                        check(err1.toString() == "connection error detected: frame with invalid size")
                    }
                Join(conn, req)
            }
        // a bad peer
        srv.codecMut().get().setMaxSendFrameSize(16384 * 4)
        val srv1 =
            run {
                srv.assertClientHandshake()
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16385, PrimitiveLayouts.U8)).eos())
                srv.recvFrame(goAway(0).frameSize())
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun configureMaxFrameSize() {
        traceInit()
        var (io, srv) = Mock.new()
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.Builder.new().maxFrameSize(16384 * 2).handshake<Bytes>(io).expect("handshake")
                val req =
                    run {
                        val resp = (client.get("https://example.com/") ?: error("response"))
                        check(resp.status() == StatusCode.OK)
                        val body = resp.intoParts().second
                        val buf = concat(body).expect("body")
                        check(buf.len() == 16385)
                    }
                Join(h2.expect("client"), req)
            }
        // a good peer
        srv.codecMut().get().setMaxSendFrameSize(16384 * 2)
        val srv1 =
            run {
                srv.assertClientHandshake()
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16385, PrimitiveLayouts.U8)).eos())
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun recvGoawayFinishesProcessedStreams() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.recvFrame(headers(3).request("GET", "https://example.com/").eos())
                srv.sendFrame(goAway(1))
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)).eos())
                // expecting a goaway of 0, since server never initiated a stream
                srv.recvFrame(goAway(0))
                // .close();
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val clientClone = client.clone()
                val req1 =
                    run {
                        val resp = (clientClone.get("https://example.com") ?: error("response"))
                        check(resp.status() == StatusCode.OK)
                        val body = resp.intoParts().second
                        val buf = concat(body).expect("body")
                        check(buf.len() == 16384)
                    }
                // this request will trigger a goaway
                val req2 =
                    run {
                        val err = client.get("https://example.com/").unwrapErr()
                        check(err.toString() == "connection error received: not a result of an error")
                    }
                join3(h2.expect("client"), req1, req2)
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun recvGoawayWithHigherLastProcessedId() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(goAway(1))
                // a bigger goaway? kaboom
                srv.sendFrame(goAway(3))
                // expecting a goaway of 0, since server never initiated a stream
                srv.recvFrame(goAway(0).protocolError())
                // .close();
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val err = conn.drive(client.get("https://example.com")).expectErr("client should error")
                check(err.reason() == Reason.PROTOCOL_ERROR)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun recvNextStreamIdUpdatedByMalformedHeaders() {
        traceInit()
        var (io, client) = Mock.new()
        val badAuth = ByteStr("not:a/good authority")
        var badHeaders: Headers =
            headers(1)
                .request("GET", "https://example.com/")
                .eos()
                .into()
        badHeaders.pseudoMut().authority = badAuth
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                // bad headers -- should error.
                client.sendFrame(badHeaders)
                client.recvFrame(reset(1).protocolError())
                // this frame is good, but the stream id should already have been incr'd
                client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
                client.recvFrame(goAway(1).protocolError())
            }
        val srv1 =
            run {
                val srv = io.github.kotlinmania.h2.server.Builder.new().maxConcurrentResetStreams(0).handshake<Bytes>(io).expect("handshake")
                val res = srv.next()!!
                val err = res.unwrapErr()
                check(err.reason() == Reason.PROTOCOL_ERROR)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun skippedStreamIdsAreImplicitlyClosed() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(5).request("GET", "https://example.com/").eos())
                // send the response on a lower-numbered stream, which should be
                // implicitly closed.
                srv.sendFrame(headers(3).response(299))
                // however, our client choose to send a RST_STREAM because it
                // can't tell if it had previously reset '3'.
                srv.recvFrame(reset(3).streamClosed())
                srv.sendFrame(headers(5).response(200).eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.Builder.new().initialStreamId(5).handshake<Bytes>(io).expect("handshake")
                val req =
                    run {
                        val res = (client.get("https://example.com/") ?: error("response"))
                        check(res.status() == StatusCode.OK)
                    }
                h2.drive(req)
                h2.expect("client")
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun sendRstStreamAllowsRecvData() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.recvFrame(reset(1).cancel())
                // sending frames after canceled!
                // note: sending 2 to consume 50% of connection window
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)).eos())
                // make sure we automatically free the connection window
                srv.recvFrame(windowUpdate(0, 16384u * 2u))
                // do a pingpong to ensure no other frames were sent
                srv.pingPong(UByteArray(8) { 1u.toUByte() })
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val req =
                    run {
                        val resp = (client.get("https://example.com/") ?: error("response"))
                        check(resp.status() == StatusCode.OK)
                        // drop resp will send a reset
                    }
                var conn1 =
                    Box.pin(run {
                        conn.expect("client")
                    })
                conn1.drive(req)
                conn1
                drop(client)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun sendRstStreamAllowsRecvTrailers() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(reset(1).cancel())
                // sending frames after canceled!
                srv.sendFrame(headers(1).field("foo", "bar").eos())
                // do a pingpong to ensure no other frames were sent
                srv.pingPong(UByteArray(8) { 1u.toUByte() })
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val req =
                    run {
                        val resp = (client.get("https://example.com/") ?: error("response"))
                        check(resp.status() == StatusCode.OK)
                        // drop resp will send a reset
                    }
                val conn1 = Box.pin(conn.expect("client"))
                conn1.drive(req)
                conn1
                drop(client)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun rstStreamExpires() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(reset(1).cancel())
                // wait till after the configured duration
                idleMs(15uL)
                srv.pingPong(UByteArray(8) { 1u.toUByte() })
                // sending frame after canceled!
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)).eos())
                // window capacity is returned
                srv.recvFrame(windowUpdate(0, 16384u * 2u))
                // and then stream error
                srv.recvFrame(reset(1).streamClosed())
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.Builder.new().resetStreamDuration(Duration.fromMillis(10uL)).handshake<Bytes>(io).expect("handshake")
                val req =
                    run {
                        val resp = (client.get("https://example.com/") ?: error("response"))
                        check(resp.status() == StatusCode.OK)
                        // drop resp will send a reset
                    }
                // no connection error should happen
                val conn1 = Box.pin(conn.expect("client"))
                conn1.drive(req)
                conn1
                drop(client)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun rstStreamMax() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.recvFrame(headers(3).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16, PrimitiveLayouts.U8)))
                srv.sendFrame(headers(3).response(200))
                srv.sendFrame(Data(3, Vec.fromElem(0u.toUByte(), 16, PrimitiveLayouts.U8)))
                srv.recvFrame(reset(1).cancel())
                srv.recvFrame(reset(3).cancel())
                // The most recently reset stream still has its grace period.
                srv.sendFrame(Data(3, Vec.fromElem(0u.toUByte(), 16, PrimitiveLayouts.U8)).eos())
                srv.pingPong(UByteArray(8) { 1u.toUByte() })
                // The oldest reset stream has lost its grace period.
                srv.sendFrame(Data(1, Vec.fromElem(0u.toUByte(), 16, PrimitiveLayouts.U8)).eos())
                srv.recvFrame(reset(1).streamClosed())
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.Builder.new().maxConcurrentResetStreams(1).handshake<Bytes>(io).expect("handshake")
                val clientClone = client.clone()
                val req1 =
                    run {
                        val resp = (clientClone.get("https://example.com/") ?: error("response1"))
                        check(resp.status() == StatusCode.OK)
                        // drop resp will send a reset
                    }
                val req2 =
                    run {
                        val resp1 = (client.get("https://example.com/") ?: error("response2"))
                        check(resp1.status() == StatusCode.OK)
                        // drop resp will send a reset
                    }
                // no connection error should happen
                var conn1 =
                    Box.pin(run {
                        conn.expect("client")
                    })
                conn1.drive(Join(req1, req2))
                conn1
                drop(client)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun reservedStateRecvWindowUpdate() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(pushPromise(1, 2).request("GET", "https://example.com/push"))
                // it'd be weird to send a window update on a push promise,
                // since the client can't send us data, but whatever. The
                // point is that it's allowed, so we're testing it.
                srv.sendFrame(windowUpdate(2, 128u))
                srv.sendFrame(headers(1).response(200).eos())
                // ping pong to ensure no goaway
                srv.pingPong(UByteArray(8) { 1u.toUByte() })
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val req =
                    run {
                        val resp = (client.get("https://example.com/") ?: error("response"))
                        check(resp.status() == StatusCode.OK)
                    }
                conn.drive(req)
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    //
    // @Test
    // fn sendDataAfterHeadersEos() (
    // h2Support.traceInit();
    //
    // let mock = mockIo.Builder.new()
    // .handshake()
    // // Write GET /
    // .write(&[
    // // GET /, no EOS
    // 0, 0, 16, 1, 5, 0, 0, 0, 1, 131, 135, 65, 139, 157, 41, 172,
    // 75, 143, 168, 233, 25, 151, 33, 233, 132
    // ])
    // .build();
    //
    // let h2 = client.handshake(mock)
    // .await.expect("handshake");
    //
    // // Send the request
    // let mut request = request.Head.default();
    // request.method = Method.Post;
    // request.uri = "https://http2.akamai.com/".parse().unwrap();
    //
    // let id = 1.into();
    // let h2 = h2.sendRequest(id, request, true).await.expect("send request");
    //
    // let body = "hello";
    //
    // // Send the data
    // let err = h2.sendData(id, body.into(), true).await.unwrapErr();
    // assertUserErr(err, UnexpectedFrameType);
    // )
    //
    // @Test
    // @ignore
    // fn exceedMaxStreams() (
    // )
    //
    @kotlin.test.Test
    public fun recvEndStreamSurvivesReset() {
        assertRecvEndStreamSurvivesReset(Reason.NO_ERROR)
    }

    @kotlin.test.Test
    public fun recvEndStreamPreservesResetReason() {
        assertRecvEndStreamSurvivesReset(Reason.INTERNAL_ERROR)
    }

    @kotlin.test.Test
    public fun recvEndStreamSurvivesGoAway() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                srv.sendFrame(headers(1).response(200).eos())
                // lastStreamId 0 makes the GOAWAY close stream 1.
                srv.sendFrame(goAway(0).reason(Reason.INTERNAL_ERROR))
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
                var (response, sendStream) = client.sendRequest(request, false).unwrap()
                // Process the GOAWAY before polling the response future.
                val reason = conn.drive(pollFn({ cx -> sendStream.pollReset(cx) })).unwrap()
                check(reason == Reason.INTERNAL_ERROR)
                val response1 = response.unwrap()
                check(response1.body().isEndStream())
                val body = response1.intoBody()
                check(body.data() == null)
                check(body.trailers().unwrap() == null)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun recvEndStreamSurvivesEof() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                srv.sendFrame(headers(1).response(200).eos())
                // Dropping the mock closes the connection.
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
                val (response, sendStream) = client.sendRequest(request, false).unwrap()
                // Run the connection until it sees EOF.
                conn.unwrap()
                val response1 = response.unwrap()
                check(response1.body().isEndStream())
                val body = response1.intoBody()
                check(body.data() == null)
                check(body.trailers().unwrap() == null)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun rstWhileClosing() {
        // Test to reproduce panic in issue #246 --- receipt of a RST_STREAM frame
        // on a stream in the Half Closed (remote) state with a queued EOS causes
        // a panic.
        traceInit()
        var (io, srv) = Mock.new()
        // Rendezvous when we've queued a trailers frame
        val (tx, rx) = channel()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(headers(1).eos())
                // Idling for a moment here is necessary to ensure that the client
                // enqueues its TRAILERS frame *before* we send the RST_STREAM frame
                // which causes the panic.
                rx.unwrap()
                // Send the RST_STREAM frame which causes the client to panic.
                srv.sendFrame(reset(1).cancel())
                srv.pingPong(UByteArray(8) { 1u.toUByte() })
                srv.recvFrame(goAway(0).noError())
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
                // The request should be left streaming.
                val req =
                    run {
                        val (resp, stream) = client.sendRequest(request, false).expect("send_request")
                        // on receipt of an EOS response from the server, transition
                        // the stream Open => Half Closed (remote).
                        val resp1 = resp.unwrap()
                        check(resp1.status() == StatusCode.OK)
                        stream
                    }
                val stream1 = conn.drive(req)
                // Enqueue trailers frame.
                stream1.sendTrailers(HeaderMap.new())
                // Signal the server mock to send RST_FRAME
                tx.send(Unit).unwrap()
                drop(stream1)
                yieldOnce()
                // yield once to allow the server mock to be polled
                // before the conn flushes its buffer
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun rstWithBufferedData() {
        // Data is buffered in `FramedWrite` and the stream is reset locally before
        // the data is fully flushed. Given that resetting a stream requires
        // clearing all associated state for that stream, this test ensures that the
        // buffered up frame is correctly handled.
        traceInit()
        // This allows the settings + headers frame through
        var (io, srv) = Mock.newWithWriteCapacity(73)
        // Synchronize the client / server on response
        val (tx, rx) = channel()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                srv.bufferBytes(128)
                srv.sendFrame(headers(1).response(204).eos())
                srv.sendFrame(reset(1).cancel())
                rx.unwrap()
                srv.unboundedBytes()
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
            }
        // A large body
        val body = Vec.fromElem(0u.toUByte(), 2 * DEFAULT_INITIAL_WINDOW_SIZE.toInt(), PrimitiveLayouts.U8)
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
                // Send the request
                var (resp, stream) = client.sendRequest(request, false).expect("send_request")
                // Send the data
                stream.sendData(body.into(), true).unwrap()
                conn.drive(resp).ok()
                tx.send(Unit).unwrap()
                conn.unwrap()
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun errWithBufferedData() {
        // Data is buffered in `FramedWrite` and the stream is reset locally before
        // the data is fully flushed. Given that resetting a stream requires
        // clearing all associated state for that stream, this test ensures that the
        // buffered up frame is correctly handled.
        traceInit()
        // This allows the settings + headers frame through
        var (io, srv) = Mock.newWithWriteCapacity(73)
        // Synchronize the client / server on response
        val (tx, rx) = channel()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                srv.bufferBytes(128)
                srv.sendFrame(headers(1).response(204).eos())
                // Send invalid data
                srv.sendBytes("\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000".encodeToByteArray().map { it.toUByte() })
                rx.unwrap()
                srv.unboundedBytes()
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
            }
        // A large body
        val body = Vec.fromElem(0, 2 * DEFAULT_INITIAL_WINDOW_SIZE.toInt())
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
                // Send the request
                var (resp, stream) = client.sendRequest(request, false).expect("send_request")
                // Send the data
                stream.sendData(body.into(), true).unwrap()
                drop(client)
                val res = tryJoin(conn, resp)
                check(res.isErr())
                tx.send(Unit).unwrap()
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun sendErrWithBufferedData() {
        // Data is buffered in `FramedWrite` and the stream is reset locally before
        // the data is fully flushed. Given that resetting a stream requires
        // clearing all associated state for that stream, this test ensures that the
        // buffered up frame is correctly handled.
        traceInit()
        // This allows the settings + headers frame through
        var (io, srv) = Mock.newWithWriteCapacity(73)
        // Synchronize the client / server on response
        val (tx, rx) = channel()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                srv.bufferBytes(128)
                srv.sendFrame(headers(1).response(204).eos())
                rx.unwrap()
                srv.unboundedBytes()
                srv.recvFrame(Data(1, Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8)))
                srv.recvFrame(reset(1).cancel())
                srv.recvFrame(goAway(0).noError())
            }
        // A large body
        val body = Vec.fromElem(0, 2 * DEFAULT_INITIAL_WINDOW_SIZE.toInt())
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
                // Send the request
                var (resp, stream) = client.sendRequest(request, false).expect("send_request")
                // Send the data
                stream.sendData(body.into(), true).unwrap()
                // Note to drive the connection, trying to flush data
                lazy({ cx ->
                    when (val matchVal = conn.pollUnpin(cx)) {
                        is Poll.Ready -> {
                            val (v) = matchVal
                            v.unwrap()
                        }
                        else -> {}
                    }
                })
                // Send a reset
                stream.sendReset(Reason.CANCEL)
                drop(stream)
                drop(client)
                conn.drive(resp).ok()
                tx.send(Unit).unwrap()
                conn.unwrap()
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun srvWindowUpdateOnLowerStreamId() {
        // See https://github.com/hyperium/h2/issues/208
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(7).request("GET", "https://example.com/").eos())
                srv.sendFrame(pushPromise(7, 2).request("GET", "https://http2.akamai.com/style.css"))
                srv.sendFrame(headers(7).response(200).eos())
                srv.recvFrame(reset(2).cancel())
                srv.sendFrame(windowUpdate(5, 66666u))
            }
        val client1 =
            run {
                var (client, h2) = io.github.kotlinmania.client.Builder.new().initialStreamId(7).handshake<Bytes>(io).unwrap()
                val request =
                    Request
                        .builder()
                        .method("GET")
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                val response =
                    run {
                        val resp = client.sendRequest(request, true).unwrap().first.expect("response")
                        check(resp.status() == StatusCode.OK)
                    }
                h2.drive(response)
                println("RESPONSE DONE")
                h2.expect("client")
                drop(client)
            }
        Join(srv1, client1)
    }

    // See https://github.com/hyperium/h2/issues/570
    @kotlin.test.Test
    public fun resetNewStreamBeforeSend() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
                // Send unexpected headers, that depends on itself, causing a framing error.
                srv.sendBytes(
                    listOf(
                        0u.toUByte(),
                        0u.toUByte(),
                        0x6u.toUByte(),
                        0x1u.toUByte(),
                        0x25u.toUByte(),
                        0u.toUByte(),
                        0u.toUByte(),
                        0u.toUByte(),
                        0x3u.toUByte(),
                        0u.toUByte(),
                        0u.toUByte(),
                        0u.toUByte(),
                        0x3u.toUByte(),
                        2u.toUByte(),
                        0x88u.toUByte(),
                    ),
                )
                srv.recvFrame(reset(3).protocolError())
                srv.recvFrame(headers(5).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(5).response(200).eos())
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val resp = conn.drive(client.get("https://example.com/")).unwrap()
                check(resp.status() == StatusCode.OK)
                // req number 2
                val resp1 = conn.drive(client.get("https://example.com/")).unwrap()
                check(resp1.status() == StatusCode.OK)
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun explicitResetWithMaxConcurrentStream() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshakeWithSettings(settings().maxConcurrentStreams(1u))
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://www.example.com/"))
                srv.sendFrame(headers(1).response(200))
                srv.recvFrame(reset(1).cancel())
                srv.recvFrame(headers(3).request("POST", "https://www.example.com/").eos())
                srv.sendFrame(headers(3).response(200))
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                run {
                    val request =
                        Request
                            .builder()
                            .method(Method.POST)
                            .uri("https://www.example.com/")
                            .body(Unit)
                            .unwrap()
                    var (resp, stream) = client.sendRequest(request, false).unwrap()
                    run {
                        val resp1 = h2.drive(resp).unwrap()
                        check(resp1.status() == StatusCode.OK)
                    }
                    stream.sendReset(Reason.CANCEL)
                }
                run {
                    val request1 =
                        Request
                            .builder()
                            .method(Method.POST)
                            .uri("https://www.example.com/")
                            .body(Unit)
                            .unwrap()
                    val (resp2, _) = client.sendRequest(request1, true).unwrap()
                    run {
                        val resp3 = h2.drive(resp2).unwrap()
                        check(resp3.status() == StatusCode.OK)
                    }
                }
                h2.unwrap()
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun implicitCancelWithMaxConcurrentStream() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshakeWithSettings(settings().maxConcurrentStreams(1u))
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://www.example.com/"))
                srv.sendFrame(headers(1).response(200))
                srv.recvFrame(reset(1).cancel())
                srv.recvFrame(headers(3).request("POST", "https://www.example.com/").eos())
                srv.sendFrame(headers(3).response(200))
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                run {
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
                    // This implicitly resets the stream with CANCEL.
                    drop(stream)
                }
                run {
                    val request1 =
                        Request
                            .builder()
                            .method(Method.POST)
                            .uri("https://www.example.com/")
                            .body(Unit)
                            .unwrap()
                    val (resp2, _) = client.sendRequest(request1, true).unwrap()
                    run {
                        val resp3 = h2.drive(resp2).unwrap()
                        check(resp3.status() == StatusCode.OK)
                    }
                }
                h2.unwrap()
            }
        Join(mock, h21)
    }
}
