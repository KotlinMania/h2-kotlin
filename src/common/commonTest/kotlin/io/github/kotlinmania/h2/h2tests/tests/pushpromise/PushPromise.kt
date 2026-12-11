// port-lint: tests tests/push_promise.rs
package io.github.kotlinmania.h2.h2tests.tests.pushpromise

import io.github.kotlinmania.client.Builder
import io.github.kotlinmania.client.handshake
import io.github.kotlinmania.futures.StreamExt
import io.github.kotlinmania.futures.TryStreamExt
import io.github.kotlinmania.futures.future.Join
import io.github.kotlinmania.h2.frames.Data
import io.github.kotlinmania.h2.h2support.src.assert.assertDefaultSettings
import io.github.kotlinmania.h2.h2support.src.assert.assertFrameEq
import io.github.kotlinmania.h2.h2support.src.frames.Mock
import io.github.kotlinmania.h2.h2support.src.frames.calm
import io.github.kotlinmania.h2.h2support.src.frames.cancel
import io.github.kotlinmania.h2.h2support.src.frames.data
import io.github.kotlinmania.h2.h2support.src.frames.eos
import io.github.kotlinmania.h2.h2support.src.frames.field
import io.github.kotlinmania.h2.h2support.src.frames.fields
import io.github.kotlinmania.h2.h2support.src.frames.headers
import io.github.kotlinmania.h2.h2support.src.frames.intoParts
import io.github.kotlinmania.h2.h2support.src.frames.maxConcurrentStreams
import io.github.kotlinmania.h2.h2support.src.frames.maxHeaderListSize
import io.github.kotlinmania.h2.h2support.src.frames.method
import io.github.kotlinmania.h2.h2support.src.frames.protocolError
import io.github.kotlinmania.h2.h2support.src.frames.pushPromise
import io.github.kotlinmania.h2.h2support.src.frames.reason
import io.github.kotlinmania.h2.h2support.src.frames.refused
import io.github.kotlinmania.h2.h2support.src.frames.request
import io.github.kotlinmania.h2.h2support.src.frames.reset
import io.github.kotlinmania.h2.h2support.src.frames.response
import io.github.kotlinmania.h2.h2support.src.frames.settings
import io.github.kotlinmania.h2.h2support.src.frames.status
import io.github.kotlinmania.h2.h2support.src.futureext.join
import io.github.kotlinmania.h2.h2support.src.mock.idleMs
import io.github.kotlinmania.h2.h2support.src.traceInit
import io.github.kotlinmania.h2.h2support.src.util.concat
import io.github.kotlinmania.h2.h2tests.tests.goaway.goAway
import io.github.kotlinmania.h2support.prelude.*
import io.github.kotlinmania.http.header.name.CONTENT_LENGTH
import io.github.kotlinmania.http.request.builder
import io.github.kotlinmania.http.request.get
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public class PushPromiseTests {
    @kotlin.test.Test
    public fun refusedPushPromisesCountTowardLocalResetLimit() {
        traceInit()
        for (limit in listOf(0, 2)) {
            var (io, srv) = Mock.new()
            val mock =
                run {
                    val settings = srv.assertClientHandshake()
                    assertFrameEq(settings, settings().maxConcurrentStreams(0u))
                    srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                    for (n in 0..limit) {
                        val id = 2u * (n + 1).toUInt()
                        srv.sendFrame(pushPromise(1, id).request("GET", "https://example.com/pushed"))
                        if (n < limit) {
                            srv.recvFrame(reset(id).refused())
                        } else {
                            srv.recvFrame(goAway(0).calm().data("too_many_internal_resets"))
                        }
                    }
                }
            val client1 =
                run {
                    var (client, conn) =
                        Builder
                            .new()
                            .maxConcurrentStreams(0)
                            .maxLocalErrorResetStreams(limit)
                            .handshake<Bytes>(io)
                            .unwrap()
                    val request = Request.get("https://example.com/").body(Unit).unwrap()
                    val (response, _) = client.sendRequest(request, true).unwrap()
                    val err = conn.unwrapErr()
                    check(err.isGoAway())
                    check(err.isLibrary())
                    check(err.reason() == Reason.ENHANCE_YOUR_CALM)
                }
            join(mock, client1)
        }
    }

    @kotlin.test.Test
    public fun recvPushOverConcurrencyLimitRefusesPromisedStreams() {
        var (io, srv) = Mock.new()
        val peer =
            run {
                srv.assertClientHandshake()
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                for (id in listOf(2, 4)) {
                    srv.sendFrame(pushPromise(1, id).request("GET", "https://example.com/push"))
                }
                for (id1 in listOf(2, 4)) {
                    srv.recvFrame(reset(id1).refused())
                }
                srv.sendFrame(headers(1).response(200).eos())
            }
        val h2 =
            run {
                var (client, conn) = Builder.new().maxConcurrentStreams(0).handshake<Bytes>(io).unwrap()
                val request =
                    Request
                        .builder()
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                val response1 = conn.drive(response).unwrap()
                check(response1.status() == StatusCode.OK)
            }
        Join(peer, h2)
    }

    @kotlin.test.Test
    public fun recvPushWorks() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(404))
                srv.sendFrame(pushPromise(1, 2).request("GET", "https://http2.akamai.com/style.css"))
                srv.sendFrame(Data(1, "").eos())
                srv.sendFrame(headers(2).response(200))
                srv.sendFrame(Data(2, "promised_data").eos())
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
                var (resp, _) = client.sendRequest(request, true).unwrap()
                val pushed = resp.pushPromises()
                val checkRespStatus =
                    run {
                        val resp1 = resp.unwrap()
                        check(resp1.status() == StatusCode.NOT_FOUND)
                    }
                val checkPushedResponse =
                    run {
                        val p =
                            pushed.andThen({ headers -> run {
                                val (request1, response) = headers.intoParts()
                                check(request1.intoParts().first.method == Method.GET)
                                val resp2 = response.unwrap()
                                check(resp2.status() == StatusCode.OK)
                                val b = concat(resp2.intoBody()).unwrap()
                                check(b == "promised_data")
                                Result.Ok<Unit, Any?>(Unit)
                            } })
                        val ps = p.collect()
                        check(1 == ps.len())
                    }
                h2.drive(Join(checkRespStatus, checkPushedResponse))
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun multipleInformationalResponsesOnPushedStream() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(pushPromise(1, 2).request("GET", "https://example.com/push"))
                srv.sendFrame(headers(1).response(200).eos())
                srv.sendFrame(headers(2).response(StatusCode.EARLY_HINTS))
                srv.sendFrame(headers(2).response(StatusCode.CONTINUE))
                srv.sendFrame(headers(2).response(StatusCode.OK).eos())
            }
        val h21 =
            run {
                var (client, h2) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                var (resp, _) = client.sendRequest(request, true).unwrap()
                val pushed = resp.pushPromises()
                val check =
                    run {
                        check(resp.unwrap().status() == StatusCode.OK)
                        val pushed1 = pushed.next()!!.unwrap()
                        val (_, response) = pushed1.intoParts()
                        check(response.unwrap().status() == StatusCode.OK)
                    }
                h2.drive(check)
                h2.expect("client")
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun pushedStreamsArentDroppedTooEarly() {
        // tests that by default, received push promises work
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(404))
                srv.sendFrame(pushPromise(1, 2).request("GET", "https://http2.akamai.com/style.css"))
                srv.sendFrame(pushPromise(1, 4).request("GET", "https://http2.akamai.com/style2.css"))
                srv.sendFrame(Data(1, "").eos())
                idleMs(10uL)
                srv.sendFrame(headers(2).response(200))
                srv.sendFrame(headers(4).response(200).eos())
                srv.sendFrame(Data(2, "").eos())
                srv.recvFrame(goAway(4))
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
                var (resp, _) = client.sendRequest(request, true).unwrap()
                val pushed = resp.pushPromises()
                val checkStatus =
                    run {
                        val resp1 = resp.unwrap()
                        check(resp1.status() == StatusCode.NOT_FOUND)
                    }
                val checkPushed =
                    run {
                        var count = 0
                        while (true) {
                            val matchVal = pushed.next()
                            if (matchVal == null) break
                            val headers = matchVal
                            val (request1, response) = headers.unwrap().intoParts()
                            check(request1.intoParts().first.method == Method.GET)
                            val resp2 = response.unwrap()
                            check(resp2.status() == StatusCode.OK)
                            count += 1
                        }
                        check(2 == count)
                    }
                drop(client)
                h2.drive(Join(checkPushed, checkStatus))
                h2.expect("client")
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun recvPushWhenPushDisabledIsConnError() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                srv.assertClientHandshake()
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(pushPromise(1, 3).request("GET", "https://http2.akamai.com/style.css"))
                srv.sendFrame(headers(1).response(200).eos())
                srv.recvFrame(goAway(0).protocolError())
            }
        val h21 =
            run {
                var (client, h2) = Builder.new().enablePush(false).handshake<Bytes>(io).unwrap()
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req =
                    run {
                        val res = client.sendRequest(request, true).unwrap().first
                        val err = res.unwrapErr()
                        check(err.toString() == "connection error detected: unspecific protocol error detected")
                    }
                // client should see a protocol error
                val conn =
                    run {
                        val res1 = h2
                        val err1 = res1.unwrapErr()
                        check(err1.toString() == "connection error detected: unspecific protocol error detected")
                    }
                Join(conn, req)
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun pendingPushPromisesResetWhenDropped() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(pushPromise(1, 2).request("GET", "https://http2.akamai.com/style.css"))
                srv.sendFrame(headers(1).response(200).eos())
                srv.recvFrame(reset(2).cancel())
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req =
                    run {
                        val resp = client.sendRequest(request, true).unwrap().first.expect("response")
                        check(resp.status() == StatusCode.OK)
                    }
                conn.drive(req)
                conn.expect("client")
                drop(client)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun reservedPushPromisesRespectMaxConcurrentStreams() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertFrameEq(settings, settings().maxConcurrentStreams(1u))
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200))
                srv.sendFrame(pushPromise(1, 2).request("GET", "https://example.com/one"))
                srv.sendFrame(pushPromise(1, 4).request("GET", "https://example.com/two"))
                srv.recvFrame(reset(4).refused())
                // Closing the first reserved stream releases its receive budget, so a
                // later promise can be accepted.
                srv.sendFrame(reset(2).cancel())
                srv.sendFrame(pushPromise(1, 6).request("GET", "https://example.com/three"))
                srv.sendFrame(Data(1, "").eos())
            }
        val client1 =
            run {
                var (client, conn) = Builder.new().maxConcurrentStreams(1).handshake<Bytes>(io).expect("handshake")
                val request =
                    Request
                        .builder()
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                var (response, _) = client.sendRequest(request, true).unwrap()
                val pushed = response.pushPromises()
                val check =
                    run {
                        val first = pushed.next()!!.unwrap()
                        check(first.request().uri().path() == "/one")
                        check(first.intoParts().second.isErr())
                        val second = pushed.next()!!.unwrap()
                        check(second.request().uri().path() == "/three")
                        check(response.unwrap().status() == StatusCode.OK)
                    }
                conn.drive(check)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun recvPushPromiseOverMaxHeaderListSize() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertFrameEq(settings, settings().maxHeaderListSize(64u))
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(pushPromise(1, 2).request("GET", "https://http2.akamai.com/style.css"))
                srv.recvFrame(reset(2).protocolError())
                srv.sendFrame(headers(1).response(200).eos())
                idleMs(10uL)
            }
        val client1 =
            run {
                var (client, conn) = Builder.new().maxHeaderListSize(64).handshake<Bytes>(io).expect("handshake")
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req =
                    run {
                        val resp = client.sendRequest(request, true).expect("send_request").first.expect("response")
                        check(resp.status() == StatusCode.OK)
                    }
                conn.drive(req)
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun recvInvalidPushPromiseHeadersIsStreamProtocolError() {
        // Unsafe method or content length is stream protocol error
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(404))
                srv.sendFrame(pushPromise(1, 2).request("POST", "https://http2.akamai.com/style.css"))
                srv.sendFrame(pushPromise(1, 4).request("GET", "https://http2.akamai.com/style.css").field(CONTENT_LENGTH, 1))
                srv.sendFrame(pushPromise(1, 6).request("GET", "https://http2.akamai.com/style.css").field(CONTENT_LENGTH, 0))
                val fields = HeaderMap.new()
                fields.append("content-length", "0".parse().unwrap())
                fields.append("content-length", "1".parse().unwrap())
                srv.sendFrame(pushPromise(1, 8).request("GET", "https://http2.akamai.com/style.css").fields(fields))
                srv.sendFrame(headers(1).response(404).eos())
                srv.recvFrame(reset(2).protocolError())
                srv.recvFrame(reset(4).protocolError())
                srv.recvFrame(reset(8).protocolError())
                srv.sendFrame(headers(6).response(200).eos())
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
                var (resp, _) = client.sendRequest(request, true).unwrap()
                val checkPushedResponse =
                    run {
                        val pushed = resp.pushPromises()
                        val p = pushed.andThen({ headers -> headers.intoParts().second })
                        val ps = p.collect()
                        // CONTENT_LENGTH = 0 is ok
                        check(1 == ps.len())
                    }
                h2.drive(checkPushedResponse)
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun recvPushPromiseWithWrongAuthorityIsStreamError() {
        // if server is foo.com, :authority = bar.com is stream error
    }

    @kotlin.test.Test
    public fun recvPushPromiseSkippedStreamId() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(pushPromise(1, 4).request("GET", "https://http2.akamai.com/style.css"))
                srv.sendFrame(pushPromise(1, 2).request("GET", "https://http2.akamai.com/style.css"))
                srv.recvFrame(goAway(0).protocolError())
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
                        val err = client.sendRequest(request, true).unwrap().first.unwrapErr()
                        check(err.toString() == "connection error detected: unspecific protocol error detected")
                    }
                // client should see a protocol error
                val conn =
                    run {
                        val res = h2
                        val err1 = res.unwrapErr()
                        check(err1.toString() == "connection error detected: unspecific protocol error detected")
                    }
                Join(conn, req)
            }
        Join(mock, h21)
    }

    @kotlin.test.Test
    public fun recvPushPromiseDupStreamId() {
        traceInit()
        var (io, srv) = Mock.new()
        val mock =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(pushPromise(1, 2).request("GET", "https://http2.akamai.com/style.css"))
                srv.sendFrame(pushPromise(1, 2).request("GET", "https://http2.akamai.com/style.css"))
                srv.recvFrame(goAway(0).protocolError())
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
                        val res = client.sendRequest(request, true).unwrap().first
                        val err = res.unwrapErr()
                        check(err.toString() == "connection error detected: unspecific protocol error detected")
                    }
                // client should see a protocol error
                val conn =
                    run {
                        val res1 = h2
                        val err1 = res1.unwrapErr()
                        check(err1.toString() == "connection error detected: unspecific protocol error detected")
                    }
                Join(conn, req)
            }
        Join(mock, h21)
    }
}
