// port-lint: tests tests/trailers.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2.h2tests.tests.trailers

import io.github.kotlinmania.client.handshake
import io.github.kotlinmania.futures.StreamExt
import io.github.kotlinmania.futures.future.Join
import io.github.kotlinmania.h2.frames.Data
import io.github.kotlinmania.h2.h2support.src.assert.assertDefaultSettings
import io.github.kotlinmania.h2.h2support.src.frames.Mock
import io.github.kotlinmania.h2.h2support.src.frames.eos
import io.github.kotlinmania.h2.h2support.src.frames.field
import io.github.kotlinmania.h2.h2support.src.frames.headers
import io.github.kotlinmania.h2.h2support.src.frames.intoParts
import io.github.kotlinmania.h2.h2support.src.frames.method
import io.github.kotlinmania.h2.h2support.src.frames.request
import io.github.kotlinmania.h2.h2support.src.frames.response
import io.github.kotlinmania.h2.h2support.src.frames.status
import io.github.kotlinmania.h2.h2support.src.futureext.join
import io.github.kotlinmania.h2.h2support.src.traceInit
import io.github.kotlinmania.h2.h2tests.tests.clientrequest.SETTINGS_ACK
import io.github.kotlinmania.h2support.prelude.*
import io.github.kotlinmania.http.request.builder
import io.github.kotlinmania.mockio.Builder
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.tokio.spawn
import io.github.kotlinmania.tokio.sync.oneshot.channel
import io.github.kotlinmania.tokio.time.timeout
import io.github.kotlinmania.tracing.info

public class TrailersTests {
    @kotlin.test.Test
    public fun recvTrailersOnly() {
        traceInit()
        val mock =
            Builder
                .new()
                .handshake()
                .write(listOf(0, 0, 0x10, 1, 5, 0, 0, 0, 1, 0x82, 0x87, 0x41, 0x8B, 0x9D, 0x29, 0xAC, 0x4B, 0x8F, 0xA8, 0xE9, 0x19, 0x97, 0x21, 0xE9, 0x84))
                .write(SETTINGS_ACK)
                .read(listOf(0, 0, 1, 1, 4, 0, 0, 0, 1, 0x88, 0, 0, 9, 1, 5, 0, 0, 0, 1, 0x40, 0x84, 0x42, 0x46, 0x9B, 0x51, 0x82, 0x3F, 0x5F))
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
        val response1 = h2.run(response).unwrap()
        check(response1.status() == StatusCode.OK)
        var (_, body) = response1.intoParts()
        // Make sure there is no body
        val chunk = h2.run(Box.pin(body.next()))
        check(chunk == null)
        val trailers = h2.run(pollFn({ cx -> body.pollTrailers(cx) })).unwrap().unwrap()
        check(1 == trailers.len())
        check(trailers["status"] == "ok")
        h2.unwrap()
    }

    @kotlin.test.Test
    public fun sendTrailersImmediately() {
        traceInit()
        val mock =
            Builder
                .new()
                .handshake().write(listOf(
                0,
                0,
                0x10,
                1,
                4,
                0,
                0,
                0,
                1,
                0x82,
                0x87,
                0x41,
                0x8B,
                0x9D,
                0x29,
                0xAC,
                0x4B,
                0x8F,
                0xA8,
                0xE9,
                0x19,
                0x97,
                0x21,
                0xE9,
                0x84,
                0,
                0,
                0x0A,
                1,
                5,
                0,
                0,
                0,
                1,
                0x40,
                0x83,
                0xF6,
                0x7A,
                0x66,
                0x84,
                0x9C,
                0xB4,
                0x50,
                0x7F,
            ))
                .write(SETTINGS_ACK)
                .read(listOf(0, 0, 1, 1, 4, 0, 0, 0, 1, 0x88, 0, 0, 0x0B, 0, 1, 0, 0, 0, 1, 0x68, 0x65, 0x6C, 0x6C, 0x6F, 0x20, 0x77, 0x6F, 0x72, 0x6C, 0x64))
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
        var (response, stream) = client.sendRequest(request, false).unwrap()
        val trailers = HeaderMap.new()
        trailers.insert("zomg", "hello".parse().unwrap())
        stream.sendTrailers(trailers).unwrap()
        val response1 = h2.run(response).unwrap()
        check(response1.status() == StatusCode.OK)
        var (_, body) = response1.intoParts()
        // There is a data chunk
        h2.run(body.next()).unwrap().unwrap()
        val chunk = h2.run(body.next())
        check(chunk == null)
        val trailers1 = h2.run(pollFn({ cx -> body.pollTrailers(cx) })).unwrap()
        check(trailers1 == null)
        h2.unwrap()
    }

    @kotlin.test.Test
    public fun recvTrailersWithoutEos() {
        // This should be a protocol error?
    }

    @kotlin.test.Test
    public fun pollTrailersBeforeDataIsConsumed() {
        traceInit()
        var (io, srv) = Mock.new()
        val (framesReadyTx, framesReadyRx) = channel()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                // 2. Receive the request.
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                // 3. Send response HEADERS followed by DATA and trailers.
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(Data(1, "hello"))
                srv.sendFrame(headers(1).field("trailer-key", "trailer-val").eos())
                // 4. Ensure all preceding frames have been processed by the client.
                srv.pingPong(UByteArray(8) { 1u.toUByte() })
                framesReadyTx.send(Unit).unwrap()
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val conn1 =
                    spawn(run {
                        conn.expect("client")
                    })
                // 1. Send the request and wait for response HEADERS.
                val resp = (client.get("https://example.com/") ?: error("response"))
                check(resp.status() == StatusCode.OK)
                val body = resp.intoBody()
                framesReadyRx.unwrap()
                var firstPoll = true
                val trailers =
                    timeout(Duration.fromSecs(1uL), pollFn({ cx ->
                        if (firstPoll) {
                            firstPoll = false
                            check(when (body.pollTrailers(cx)) {
                                Poll.Pending -> true
                                else -> false
                            }) { "poll_trailers should be Pending when DATA is buffered" }
                            run {
                                val matchVal = body.pollData(cx)
                                when {
                                    matchVal is Poll.Ready && matchVal.value != null && matchVal.value is Result.Ok -> {
                                        val data = (matchVal.value!!).okValue()
                                        check(data == "hello")
                                    }
                                    else -> {
                                        val other = matchVal
                                        error("expected DATA, got $other")
                                    }
                                }
                            }
                            check(run {
                                val matchVal1 = body.pollData(cx)
                                when {
                                    matchVal1 is Poll.Ready && matchVal1.value == null -> true
                                    else -> false
                                }
                            })
                            Poll.Pending
                        } else {
                            body.pollTrailers(cx)
                        }
                    })
                        .wakened()).expect("poll_trailers was not woken").expect("trailers result").expect("should have trailers")
                check(trailers["trailer-key"] == "trailer-val")
                conn1.unwrap()
            }
        join(srv1, client1)
    }

    @kotlin.test.Test
    public fun sendTrailersRejectsConnectionSpecificHeaders() {
        // RFC 9113 §8.2.2: endpoints MUST NOT *generate* an HTTP/2 message containing
        // connection-specific header fields. That obligation applies to trailer HEADERS
        // blocks just as it does to the main header block. `sendHeaders` already rejects
        // these; this test pins the same behavior for `sendTrailers` (previously the only
        // send path that let them through onto the wire).
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                // The client opens the stream, then locally rejects every bad trailer (nothing
                // hits the wire for those), and finally sends a *valid* trailer to close cleanly.
                srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                srv.recvFrame(headers(1).field("x-trailer", "ok").eos())
                srv.sendFrame(headers(1).response(200).eos())
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method("POST")
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).unwrap()
                // Every connection-specific header must be rejected in a trailer block.
                for (name in listOf("connection", "keep-alive", "proxy-connection", "transfer-encoding", "upgrade")) {
                    val trailers = HeaderMap.new()
                    trailers.insert(name, "x".parse().unwrap())
                    val err = stream.sendTrailers(trailers).expectErr(name)
                    check(err.toString() == "user error: malformed headers")
                }
                // TE is connection-specific unless it is exactly `TE: trailers`.
                val teBad = HeaderMap.new()
                teBad.insert("te", "chunked".parse().unwrap())
                val err1 = stream.sendTrailers(teBad).expectErr("te: chunked")
                check(err1.toString() == "user error: malformed headers")
                // The rejections above must not have corrupted stream state: a clean trailer
                // still sends and the exchange completes normally.
                val good = HeaderMap.new()
                good.insert("x-trailer", "ok".parse().unwrap())
                stream.sendTrailers(good).expect("valid trailer should send")
                val response1 = conn.drive(response).unwrap()
                check(response1.status() == StatusCode.OK)
                conn.unwrap()
            }
        Join(srv1, client1)
    }
}
