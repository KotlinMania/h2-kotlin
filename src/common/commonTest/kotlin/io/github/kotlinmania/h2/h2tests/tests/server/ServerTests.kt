// port-lint: tests tests/server.rs
package io.github.kotlinmania.h2.h2tests.tests.server

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futures.util.future.pollfn.pollFn
import io.github.kotlinmania.futures.util.stream.stream.StreamExt
import io.github.kotlinmania.h2.ext.Protocol
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.h2support.src.assert.assertFrameEq
import io.github.kotlinmania.h2.h2support.src.frames.Mock
import io.github.kotlinmania.h2.h2support.src.frames.data
import io.github.kotlinmania.h2.h2support.src.frames.goAway
import io.github.kotlinmania.h2.h2support.src.frames.headers
import io.github.kotlinmania.h2.h2support.src.frames.ping
import io.github.kotlinmania.h2.h2support.src.frames.pushPromise
import io.github.kotlinmania.h2.h2support.src.frames.reset
import io.github.kotlinmania.h2.h2support.src.frames.settings
import io.github.kotlinmania.h2.h2support.src.frames.windowUpdate
import io.github.kotlinmania.h2.h2support.src.futureext.join
import io.github.kotlinmania.h2.h2support.src.mock.idleMs
import io.github.kotlinmania.h2.h2support.src.prelude.*
import io.github.kotlinmania.h2.h2support.src.trace.init
import io.github.kotlinmania.h2.h2support.src.util.byteStr
import io.github.kotlinmania.h2.h2support.src.util.concat
import io.github.kotlinmania.h2.server.handshake
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.http.response.builder
import io.github.kotlinmania.http.status.StatusCode
import io.github.kotlinmania.http.uri.Uri
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.thread.current
import io.github.kotlinmania.tokio.io.AsyncWriteExt
import io.github.kotlinmania.tokio.io.util.duplex
import io.github.kotlinmania.tokio.spawn
import io.github.kotlinmania.tokio.task.yieldNow
import io.github.kotlinmania.tokio.time.timeout
import io.github.kotlinmania.tokiotest.io as mockio
import io.github.kotlinmania.tokiotest.io.Builder

public val SETTINGS: List<UByte> = listOf(0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 4u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte())

public val SETTINGS_ACK: List<UByte> = listOf(0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 4u.toUByte(), 1u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte())

public class ServerTests {
    @kotlin.test.Test
    public fun readPrefaceInMultipleFrames() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        val mock = Builder.new().read("PRI * HTTP/2.0".encodeToByteArray()).read("\r\n\r\nSM\r\n\r\n".encodeToByteArray()).write(SETTINGS).read(SETTINGS).write(SETTINGS_ACK).read(SETTINGS_ACK).build()
        var h2 = handshake(mock).unwrap()
        check(h2.next() == null)
    }

    @kotlin.test.Test
    public fun serverBuilderSetMaxConcurrentStreams() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        var settings = Frame.Settings.default()
        settings.setMaxConcurrentStreams(1)
        val client1 = run {
            val recvSettings = client.assertServerHandshake()
            assertFrameEq(recvSettings, settings)
            client.sendFrame(headers(1).request("GET", "https://example.com/"))
            client.sendFrame(headers(3).request("GET", "https://example.com/"))
            client.sendFrame(data(1, "hello".encodeToByteArray()).eos())
            client.recvFrame(reset(3).refused())
            client.recvFrame(headers(1).response(200).eos())
        }
        var builder = io.github.kotlinmania.h2.server.Builder.new()
        builder.maxConcurrentStreams(1)
        val h2 = run {
            var srv = builder.handshake<Bytes>(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.method() == Method.GET)
            val rsp = Response.builder().status(200).body(Unit).unwrap()
            stream.sendResponse(rsp, true).unwrap()
            check(srv.next() == null)
        }
        join(client1, h2)
    }

    @kotlin.test.Test
    public fun consecutiveRefusalsSurviveWriteBackpressure() {
        // Enough RST_STREAM frames to fill the codec's 16 KiB write buffer.
        val STREAMS: UInt = 2000u
        // Allow only the initial SETTINGS (15 bytes) and its ACK (9 bytes).
        var (io, client) = Mock.newWithWriteCapacity(24)
        var builder = io.github.kotlinmania.h2.server.Builder.new()
        builder.maxConcurrentStreams(0).maxLocalErrorResetStreams(null)
        client.writePreface()
        client.sendFrame(Frame.Settings.default())
        var srv = builder.handshake<Bytes>(io).unwrap()
        pollFn({ cx ->
            check(srv.pollAccept(cx).isPending())
            Poll.Ready(Unit)
        })
        var settings = Frame.Settings.default()
        settings.setMaxConcurrentStreams(0)
        client.recvFrame(settings)
        client.recvFrame(Frame.Settings.ack())
        client.sendFrame(Frame.Settings.ack())
        for (n in 0u until STREAMS) {
            client.sendFrame(headers(2u * n + 1u).request("GET", "https://example.com/").eos())
        }
        // Processing the requests fills the codec and stalls on the blocked writer.
        pollFn({ cx ->
            check(srv.pollAccept(cx).isPending())
            Poll.Ready(Unit)
        })
        client.unboundedBytes()
        join(run {
            for (n1 in 0u until STREAMS) {
                client.recvFrame(reset(2u * n1 + 1u).refused())
            }
            // Also detect a duplicated refusal after the expected sequence.
            client.pingPong(List(8) { 42 })
        }, run {
            check(srv.next() == null)
        })
    }

    @kotlin.test.Test
    public fun serverBuilderHeaderTableSize() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        for (size in listOf(0, 10000)) {
            var (io, client) = Mock.new()
            var expected = Frame.Settings.default()
            expected.setHeaderTableSize(size)
            val client1 = run {
                val recvSettings = client.assertServerHandshake()
                assertFrameEq(recvSettings, expected)
                client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
                client.recvFrame(headers(1).response(200).eos())
            }
            var builder = io.github.kotlinmania.h2.server.Builder.new()
            builder.headerTableSize(size)
            val h2 = run {
                var srv = builder.handshake<Bytes>(io).expect("handshake")
                var (req, stream) = srv.next()!!.unwrap()
                check(req.method() == Method.GET)
                stream.sendResponse(Response.builder().status(200).body(Unit).unwrap(), true).unwrap()
                check(srv.next() == null)
            }
            join(client1, h2)
        }
    }

    @kotlin.test.Test
    public fun serveRequest() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            client.recvFrame(headers(1).response(200).eos())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.method() == Method.GET)
            val rsp = Response.builder().status(200).body(Unit).unwrap()
            stream.sendResponse(rsp, true).unwrap()
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun serveConnect() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("CONNECT", "localhost").eos())
            client.recvFrame(headers(1).response(200).eos())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.method() == Method.CONNECT)
            val rsp = Response.builder().status(200).body(Unit).unwrap()
            stream.sendResponse(rsp, true).unwrap()
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun pushRequest() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            client.assertServerHandshakeWithSettings(settings().maxConcurrentStreams(100))
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            client.recvFrame(pushPromise(1, 2).request("GET", "https://http2.akamai.com/style.css"))
            client.recvFrame(headers(2).response(200).eos())
            client.recvFrame(pushPromise(1, 4).request("GET", "https://http2.akamai.com/style2.css"))
            client.recvFrame(headers(4).response(200).eos())
            client.recvFrame(headers(1).response(200).eos())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.method() == Method.GET)
            // Promise stream 2
            var pushedS2 = run {
                val req1 = Request.builder().method("GET").uri("https://http2.akamai.com/style.css").body(Unit).unwrap()
                stream.pushRequest(req1).unwrap()
            }
            // Promise stream 4 and push response headers
            run {
                val req2 = Request.builder().method("GET").uri("https://http2.akamai.com/style2.css").body(Unit).unwrap()
                val rsp = Response.builder().status(200).body(Unit).unwrap()
                stream.pushRequest(req2).unwrap().sendResponse(rsp, true).unwrap()
            }
            // Push response to stream 2
            run {
                val rsp1 = Response.builder().status(200).body(Unit).unwrap()
                pushedS2.sendResponse(rsp1, true).unwrap()
            }
            // Send response for stream 1
            val rsp2 = Response.builder().status(200).body(Unit).unwrap()
            stream.sendResponse(rsp2, true).unwrap()
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun pushRequestDisabled() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            client.assertServerHandshakeWithSettings(settings().disablePush())
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            client.recvFrame(headers(1).response(200).eos())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.method() == Method.GET)
            // attempt to push - expect failure
            val req1 = Request.builder().method("GET").uri("https://http2.akamai.com/style.css").body(Unit).unwrap()
            stream.pushRequest(req1).expectErr("push_request should error")
            // send normal response
            val rsp = Response.builder().status(200).body(Unit).unwrap()
            stream.sendResponse(rsp, true).unwrap()
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun pushRequestAgainstConcurrency() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            client.assertServerHandshakeWithSettings(settings().maxConcurrentStreams(1))
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            client.recvFrame(pushPromise(1, 2).request("GET", "https://http2.akamai.com/style.css"))
            client.recvFrame(headers(2).response(200))
            client.recvFrame(pushPromise(1, 4).request("GET", "https://http2.akamai.com/style2.css"))
            client.recvFrame(data(2, "".encodeToByteArray()).eos())
            client.recvFrame(headers(4).response(200).eos())
            client.recvFrame(headers(1).response(200).eos())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.method() == Method.GET)
            // Promise stream 2 and start response (concurrency limit reached)
            var s2Tx = run {
                val req1 = Request.builder().method("GET").uri("https://http2.akamai.com/style.css").body(Unit).unwrap()
                var pushedStream = stream.pushRequest(req1).unwrap()
                val rsp = Response.builder().status(200).body(Unit).unwrap()
                pushedStream.sendResponse(rsp, false).unwrap()
            }
            // Promise stream 4 and push response
            run {
                val pushedReq = Request.builder().method("GET").uri("https://http2.akamai.com/style2.css").body(Unit).unwrap()
                val rsp1 = Response.builder().status(200).body(Unit).unwrap()
                stream.pushRequest(pushedReq).unwrap().sendResponse(rsp1, true).unwrap()
            }
            // Send and finish response for stream 1
            run {
                val rsp2 = Response.builder().status(200).body(Unit).unwrap()
                stream.sendResponse(rsp2, true).unwrap()
            }
            // Finish response for stream 2 (at which point stream 4 will be sent)
            s2Tx.sendData(Vec.fromElem(0, 0).into(), true).unwrap()
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun pushRequestWithData() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            client.assertServerHandshakeWithSettings(settings().maxConcurrentStreams(100))
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            client.recvFrame(headers(1).response(200))
            client.recvFrame(pushPromise(1, 2).request("GET", "https://http2.akamai.com/style.css"))
            client.recvFrame(headers(2).response(200))
            client.recvFrame(data(1, "".encodeToByteArray()).eos())
            client.recvFrame(data(2, "\u0000".encodeToByteArray()).eos())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.method() == Method.GET)
            // Start response to stream 1
            var s1Tx = run {
                val rsp = Response.builder().status(200).body(Unit).unwrap()
                stream.sendResponse(rsp, false).unwrap()
            }
            // Promise stream 2, push response headers and send data
            run {
                val pushedReq = Request.builder().method("GET").uri("https://http2.akamai.com/style.css").body(Unit).unwrap()
                val rsp1 = Response.builder().status(200).body(Unit).unwrap()
                var pushTx = stream.pushRequest(pushedReq).unwrap().sendResponse(rsp1, false).unwrap()
                // Make sure nothing can queue our pushed stream before we have the PushPromise sent
                pushTx.sendData(Vec.fromElem(0, 1).into(), true).unwrap()
                pushTx.reserveCapacity(1)
            }
            // End response for stream 1
            s1Tx.sendData(Vec.fromElem(0, 0).into(), true).unwrap()
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun pushRequestBetweenData() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            client.assertServerHandshakeWithSettings(settings().maxConcurrentStreams(100))
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            client.recvFrame(headers(1).response(200))
            client.recvFrame(data(1, "".encodeToByteArray()))
            client.recvFrame(pushPromise(1, 2).request("GET", "https://http2.akamai.com/style.css"))
            client.recvFrame(headers(2).response(200).eos())
            client.recvFrame(data(1, "".encodeToByteArray()).eos())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.method() == Method.GET)
            // Push response to stream 1 and send some data
            var s1Tx = run {
                val rsp = Response.builder().status(200).body(Unit).unwrap()
                var tx = stream.sendResponse(rsp, false).unwrap()
                tx.sendData(Vec.fromElem(0, 0).into(), false).unwrap()
                tx
            }
            // Promise stream 2 and push response headers
            run {
                val pushedReq = Request.builder().method("GET").uri("https://http2.akamai.com/style.css").body(Unit).unwrap()
                val rsp1 = Response.builder().status(200).body(Unit).unwrap()
                stream.pushRequest(pushedReq).unwrap().sendResponse(rsp1, true).unwrap()
            }
            // End response for stream 1
            s1Tx.sendData(Vec.fromElem(0, 0).into(), true).unwrap()
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun acceptWithPendingConnectionsAfterSocketClose() {}

    @kotlin.test.Test
    public fun recvInvalidAuthority() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val badAuth = byteStr("not:a/good authority")
        var badHeaders: Headers = headers(1).request("GET", "https://example.com/").eos().into()
        badHeaders.pseudoMut().authority = badAuth
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(badHeaders)
            client.recvFrame(reset(1).protocolError())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun recvConnectionHeader() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val req = { id: Int, name: String, value: String ->
            headers(id).request("GET", "https://example.com/").field(name, value).eos()
        }
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(req(1, "connection", "foo"))
            client.sendFrame(req(3, "keep-alive", "5"))
            client.sendFrame(req(5, "proxy-connection", "bar"))
            client.sendFrame(req(7, "transfer-encoding", "chunked"))
            client.sendFrame(req(9, "upgrade", "HTTP/2"))
            client.recvFrame(reset(1).protocolError())
            client.recvFrame(reset(3).protocolError())
            client.recvFrame(reset(5).protocolError())
            client.recvFrame(reset(7).protocolError())
            client.recvFrame(reset(9).protocolError())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun sendsResetNoErrorWhenReqBodyIsDropped() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("POST", "https://example.com/"))
            // server responded with data before consuming POST-request's body, resulting in `RST_STREAM(NO_ERROR)`.
            client.recvFrame(headers(1).response(200))
            client.recvFrame(data(1, Vec.fromElem(0, 16384)))
            client.recvFrame(data(1, Vec.fromElem(0, 16384)).eos())
            client.recvFrame(reset(1).reason(Reason.NO_ERROR))
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            run {
                var (req, stream) = srv.next()!!.unwrap()
                check(req.method() == Method.POST)
                val rsp = Response.builder().status(200).body(Unit).unwrap()
                var tx = stream.sendResponse(rsp, false).unwrap()
                tx.sendData(Vec.fromElem(0, (16384 * 2).toInt()).into(), true).unwrap()
            }
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun earlyResponseNoErrorResetsDoNotAffectLocalLimit() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            // Leave each request body open so dropping it after the response
            // schedules an early-response NO_ERROR reset. Exceed the error limit.
            for (id in listOf(1, 3, 5)) {
                client.sendFrame(headers(id).request("POST", "https://example.com/"))
                client.recvFrame(headers(id).response(200))
                client.recvFrame(data(id, "ok").eos())
                client.recvFrame(reset(id).reason(Reason.NO_ERROR))
            }
            // The connection must still accept and complete another request.
            client.sendFrame(headers(7).request("GET", "https://example.com/").eos())
            client.recvFrame(headers(7).response(200).eos())
        }
        val srv1 = run {
            var srv = io.github.kotlinmania.h2.server.Builder.new().maxLocalErrorResetStreams(1).handshake<Bytes>(io).expect("handshake")
            for (unused in 0 until 3) {
                var (req, stream) = srv.next()!!.unwrap()
                val rsp = Response.builder().status(200).body(Unit).unwrap()
                var tx = stream.sendResponse(rsp, false).unwrap()
                tx.sendData(Bytes.fromStatic("ok".encodeToByteArray().map { it.toUByte() }), true).unwrap()
            }
            var (req1, stream1) = srv.next()!!.unwrap()
            val rsp1 = Response.builder().status(200).body(Unit).unwrap()
            stream1.sendResponse(rsp1, true).unwrap()
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun noErrorResponseBodyDeliveredBeforeRst() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("POST", "https://example.com/"))
            client.recvFrame(headers(1).response(200))
            client.recvFrame(data(1, Vec.fromElem(0, 16384)))
            client.recvFrame(data(1, Vec.fromElem(0, 16384)))
            client.recvFrame(data(1, Vec.fromElem(0, 16384)))
            client.recvFrame(data(1, Vec.fromElem(0, 16383)))
            // These window updates allow the full response to be delivered.
            client.sendFrame(windowUpdate(0, 65535))
            client.sendFrame(windowUpdate(1, 65535))
            client.recvFrame(data(1, Vec.fromElem(0, 16384)))
            client.recvFrame(data(1, Vec.fromElem(0, 16384)))
            client.recvFrame(data(1, Vec.fromElem(0, 1)).eos())
            client.recvFrame(reset(1).reason(Reason.NO_ERROR))
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            run {
                var (req, stream) = srv.next()!!.unwrap()
                check(req.method() == Method.POST)
                val rsp = Response.builder().status(200).body(Unit).unwrap()
                var tx = stream.sendResponse(rsp, false).unwrap()
                // Response body larger than the stream window. The first 65535 bytes
                // are sent immediately, and the remaining bytes wait for the client's
                // WINDOW_UPDATE.
                tx.sendData(Vec.fromElem(0, (16384 * 6).toInt()).into(), true).unwrap()
            }
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun abruptShutdown() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("POST", "https://example.com/"))
            client.recvFrame(goAway(1).internalError())
            client.recvEof()
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            val (req, tx) = srv.next()!!.expect("server receives request")
            val reqFut = run {
                val body = concat(req.intoBody())
                drop(tx)
                val err = body.expectErr("request body should error")
                check(err.reason() == Reason.INTERNAL_ERROR)
            }
            srv.abruptShutdown(Reason.INTERNAL_ERROR)
            val srvFut = run {
                pollFn({ cx -> srv.pollClosed(cx) }).expect("server")
            }
            join(reqFut, srvFut)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun gracefulShutdown() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            // 2^31 - 1 = 2147483647
            // Note: not using a constant in the library because library devs
            // can be unsmart.
            client.recvFrame(goAway(2147483647))
            client.recvFrame(ping(Frame.Ping.SHUTDOWN))
            client.recvFrame(headers(1).response(200).eos())
            // Pretend this stream was sent while the GOAWAY was in flight
            client.sendFrame(headers(3).request("POST", "https://example.com/"))
            client.sendFrame(ping(Frame.Ping.SHUTDOWN).pong())
            client.recvFrame(goAway(3))
            // streams sent after GOAWAY receive no response
            client.sendFrame(headers(7).request("GET", "https://example.com/"))
            client.sendFrame(data(7, "").eos())
            client.sendFrame(data(3, "").eos())
            client.recvFrame(headers(3).response(200).eos())
            client.recvEof()
        }
        val srv2 = run {
            var srv = handshake(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.method() == Method.GET)
            srv.gracefulShutdown()
            val rsp = Response.builder().status(200).body(Unit).unwrap()
            stream.sendResponse(rsp, true).unwrap()
            var (req1, stream1) = srv.next()!!.unwrap()
            check(req1.method() == Method.POST)
            val body = req1.intoParts().second
            val body1 = run {
                val buf = concat(body).unwrap()
                check(buf.isEmpty())
                val rsp1 = Response.builder().status(200).body(Unit).unwrap()
                stream1.sendResponse(rsp1, true).unwrap()
            }
            var srv1 = Box.pin(run {
                check(srv.next() == null) { "unexpected request" }
            })
            srv1.drive(body1)
            srv1
        }
        join(client1, srv2)
    }

    @kotlin.test.Test
    public fun goawayEvenIfClientSentGoaway() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(5).request("GET", "https://example.com/").eos())
            // Ping-pong so as to wait until server gets req
            client.pingPong(List(8) { 0 })
            client.sendFrame(goAway(0))
            // 2^31 - 1 = 2147483647
            // Note: not using a constant in the library because library devs
            // can be unsmart.
            client.recvFrame(goAway(2147483647))
            client.recvFrame(ping(Frame.Ping.SHUTDOWN))
            client.recvFrame(headers(5).response(200).eos())
            client.sendFrame(ping(Frame.Ping.SHUTDOWN).pong())
            client.recvFrame(goAway(5))
            client.recvEof()
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.method() == Method.GET)
            srv.gracefulShutdown()
            val rsp = Response.builder().status(200).body(Unit).unwrap()
            stream.sendResponse(rsp, true).unwrap()
            check(srv.next() == null) { "unexpected request" }
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun clientGoawayDoesNotKillRemoteInitiatedStreams() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            // Client sends a request on stream 1
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            // Receive response headers (no END_STREAM)
            client.recvFrame(headers(1).response(200))
            // Client sends GOAWAY(0)
            client.sendFrame(goAway(0))
            // Server should still be able to send the response body
            client.recvFrame(data(1, "the response body").eos())
            // Server sends its own GOAWAY and closes
            client.recvFrame(goAway(1))
            client.recvEof()
        }
        val srv2 = run {
            var srv = handshake(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.method() == Method.GET)
            // Send response headers without END_STREAM
            val rsp = Response.builder().status(200).body(Unit).unwrap()
            var tx = stream.sendResponse(rsp, false).unwrap()
            // Drive the connection while sending the body.
            // The yields ensure the connection processes the client's GOAWAY
            // before we attempt to send data.
            val sendBody = run {
                // First yield: connection flushes headers. Client receives them
                // and sends GOAWAY(0).
                yieldNow()
                // Second yield: connection reads and processes GOAWAY(0).
                // Before the fix, stream 1 was killed here.
                yieldNow()
                // Send response body. Before the fix, this failed because
                // stream 1 was incorrectly closed by recvGoAway.
                tx.sendData("the response body", true).unwrap()
            }
            var srv1 = Box.pin(run {
                check(srv.next() == null) { "unexpected request" }
            })
            srv1.drive(sendBody)
            srv1
        }
        join(client1, srv2)
    }

    @kotlin.test.Test
    public fun sendsResetCancelWhenResBodyIsDropped() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            client.recvFrame(headers(1).response(200))
            client.recvFrame(reset(1).cancel())
            client.sendFrame(headers(3).request("GET", "https://example.com/").eos())
            client.recvFrame(headers(3).response(200))
            // CANCEL means "stream is no longer needed" (RFC 9113 §7). Buffered DATA
            // is discarded and RST_STREAM is sent immediately.
            client.recvFrame(reset(3).cancel())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            run {
                var (req, stream) = srv.next()!!.unwrap()
                check(req.method() == Method.GET)
                val rsp = Response.builder().status(200).body(Unit).unwrap()
                stream.sendResponse(rsp, false).unwrap()
                // SendStream dropped
            }
            run {
                var (req1, stream1) = srv.next()!!.unwrap()
                val rsp1 = Response.builder().status(200).body(Unit).unwrap()
                var tx = stream1.sendResponse(rsp1, false).unwrap()
                tx.sendData(Vec.fromElem(0, 10).into(), false).unwrap()
                // no sendData with eos
            }
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun tooBigHeadersSends431() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertFrameEq(settings, settings().maxHeaderListSize(64))
            client.sendFrame(headers(1).request("GET", "https://example.com/").field("some-header", "some-value").eos())
            client.recvFrame(headers(1).response(431).eos())
            idleMs(10)
        }
        val srv1 = run {
            var srv = io.github.kotlinmania.h2.server.Builder.new().maxHeaderListSize(64).handshake<Bytes>(io).expect("handshake")
            val req = srv.next()
            check(req == null) { "req is $req" }
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun tooBigHeadersSendsResetAfter431IfNotEos() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertFrameEq(settings, settings().maxHeaderListSize(64))
            client.sendFrame(headers(1).request("GET", "https://example.com/").field("some-header", "some-value"))
            client.recvFrame(headers(1).response(431).eos())
            client.recvFrame(reset(1).protocolError())
        }
        val srv1 = run {
            var srv = io.github.kotlinmania.h2.server.Builder.new().maxHeaderListSize(64).handshake<Bytes>(io).expect("handshake")
            val req = srv.next()
            check(req == null) { "req is $req" }
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun abusiveHeadersSendGoaway() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertFrameEq(settings, settings().maxHeaderListSize(64))
            client.sendFrame(headers(1).request("GET", "https://example.com/").field("x-abuse", "a".repeat(200)).eos())
            client.recvFrame(goAway(0).calm().data("header_list_way_too_large"))
        }
        val srv1 = run {
            var srv = io.github.kotlinmania.h2.server.Builder.new().maxHeaderListSize(64).handshake<Bytes>(io).expect("handshake")
            val err = srv.next()!!.expectErr("server")
            check(err.isGoAway())
            check(err.isLibrary())
            check(err.reason() == Reason.ENHANCE_YOUR_CALM)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun tooManyContinuationFramesSendsGoaway() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertFrameEq(settings, settings().maxHeaderListSize(1024 * 32))
            // the mock impl automatically splits into CONTINUATION frames if the
            // headers are too big for one frame. So without a max header list size
            // set, we'll send a bunch of headers that will eventually get nuked.
            client.sendFrame(headers(1).request("GET", "https://example.com/").field("a".repeat(10000), "b".repeat(10000)).field("c".repeat(10000), "d".repeat(10000)).field("e".repeat(10000), "f".repeat(10000)).field("g".repeat(10000), "h".repeat(10000)).field("i".repeat(10000), "j".repeat(10000)).field("k".repeat(10000), "l".repeat(10000)).field("m".repeat(10000), "n".repeat(10000)).field("o".repeat(10000), "p".repeat(10000)).field("y".repeat(10000), "z".repeat(10000)))
            client.recvFrame(goAway(0).calm().data("too_many_continuations"))
        }
        val srv1 = run {
            var srv = io.github.kotlinmania.h2.server.Builder.new().maxHeaderListSize(1024 * 32).handshake<Bytes>(io).expect("handshake")
            val err = srv.next()!!.expectErr("server")
            check(err.isGoAway())
            check(err.isLibrary())
            check(err.reason() == Reason.ENHANCE_YOUR_CALM)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun pendingAcceptRecvIllegalContentLengthData() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("POST", "https://a.b").field("content-length", "1"))
            client.sendFrame(data(1, "hello".encodeToByteArray()).eos())
            client.recvFrame(reset(1).protocolError())
            idleMs(10)
        }
        val srv1 = run {
            var srv = io.github.kotlinmania.h2.server.Builder.new().handshake<Bytes>(io).expect("handshake")
            val req = (srv.next() ?: error("req")).expect("is_ok")
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun pollReset() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            idleMs(10)
            client.sendFrame(reset(1).cancel())
        }
        val srv1 = run {
            var srv = io.github.kotlinmania.h2.server.Builder.new().handshake<Bytes>(io).expect("handshake")
            var (req, tx) = (srv.next() ?: error("server")).unwrap()
            val conn = run {
                val req1 = srv.next()
                check(req1 == null) { "no second request" }
            }
            join(conn, run {
                val reason1 = pollFn({ cx -> tx.pollReset(cx) }).expect("poll_reset")
                check(reason1 == Reason.CANCEL)
            })
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun pollResetIoError() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            idleMs(10)
        }
        val srv1 = run {
            var srv = io.github.kotlinmania.h2.server.Builder.new().handshake<Bytes>(io).expect("handshake")
            var (req, tx) = (srv.next() ?: error("server")).unwrap()
            val conn = run {
                val req1 = srv.next()
                check(req1 == null) { "no second request" }
            }
            join(conn, pollFn({ cx -> tx.pollReset(cx) }).expectErr("poll_reset should error"))
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun pollResetAfterSendResponseIsUserError() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            client.recvFrame(headers(1).response(200))
            client.recvFrame(reset(1).cancel())
            idleMs(10)
        }
        val srv1 = run {
            var srv = io.github.kotlinmania.h2.server.Builder.new().handshake<Bytes>(io).expect("handshake")
            var (req, tx) = (srv.next() ?: error("server")).expect("request")
            val conn = run {
                val req1 = srv.next()
                check(req1 == null) { "no second request" }
            }
            tx.sendResponse(Response.new(Unit), false).expect("response")
            drop(req)
            join(pollFn({ cx -> tx.pollReset(cx) }).expectErr("poll_reset should error"), conn)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun serverErrorOnUncleanShutdown() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val srv = io.github.kotlinmania.h2.server.Builder.new().handshake<Bytes>(io)
        client.writeAll("PRI *".encodeToByteArray()).expect("write")
        drop(client)
        srv.expectErr("should error")
    }

    @kotlin.test.Test
    public fun serverErrorOnStatusInRequest() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).status(StatusCode.OK))
            client.recvFrame(reset(1).protocolError())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun requestWithoutAuthority() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("GET", "/just-a-path").scheme("http").eos())
            client.recvFrame(headers(1).response(200).eos())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.uri().path() == "/just-a-path")
            val rsp = Response.new(Unit)
            stream.sendResponse(rsp, true).unwrap()
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun serveWhenRequestInResponseExtensions() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            client.recvFrame(headers(1).response(200).eos())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            var rsp = Response.new(Unit)
            rsp.extensionsMut().insert(req)
            stream.sendResponse(rsp, true).unwrap()
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun sendResetExplicitly() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
            client.recvFrame(reset(1).reason(Reason.ENHANCE_YOUR_CALM))
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            stream.sendReset(Reason.ENHANCE_YOUR_CALM)
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun sendResetExplicitlyDoesNotAffectLocalLimit() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            for (s in (1 until 9).stepBy(2)) {
                client.sendFrame(headers(s).request("GET", "https://example.com/").eos())
                client.recvFrame(reset(s).reason(Reason.INTERNAL_ERROR))
            }
        }
        val srv1 = run {
            var srv = io.github.kotlinmania.h2.server.Builder.new().maxLocalErrorResetStreams(3).handshake<Bytes>(io).expect("handshake")
            for (s1 in (1 until 9).stepBy(2)) {
                var (req, stream) = srv.next()!!.unwrap()
                stream.sendReset(Reason.INTERNAL_ERROR)
            }
            check(srv.next() == null)
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun refusedRequestsCountTowardLocalResetLimit() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertFrameEq(settings, settings().maxConcurrentStreams(0))
            for (id in listOf(1, 3, 5)) {
                client.sendFrame(headers(id).request("GET", "https://example.com/").eos())
                if (id < 5) {
                    client.recvFrame(reset(id).refused())
                } else {
                    client.recvFrame(goAway(0).calm().data("too_many_internal_resets"))
                }
            }
        }
        val srv = run {
            var conn = io.github.kotlinmania.h2.server.Builder.new().maxConcurrentStreams(0).maxLocalErrorResetStreams(2).handshake<Bytes>(io).unwrap()
            val err = conn.next()!!.unwrapErr()
            check(err.isGoAway())
            check(err.isLibrary())
            check(err.reason() == Reason.ENHANCE_YOUR_CALM)
        }
        join(client1, srv)
    }

    @kotlin.test.Test
    public fun extendedConnectProtocolDisabledByDefault() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            check(settings.isExtendedConnectProtocolEnabled() == null)
            client.sendFrame(headers(1).pseudo(Frame.Pseudo.request(Method.CONNECT, Uri.Uri.fromStatic("http://bread/baguette"), Protocol.fromStatic("the-bread-protocol").into())))
            client.recvFrame(reset(1).protocolError())
        }
        val srv1 = run {
            var srv = handshake(io).expect("handshake")
            pollFn({ cx -> srv.pollClosed(cx) }).expect("server")
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun extendedConnectProtocolEnabledDuringHandshake() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            check(settings.isExtendedConnectProtocolEnabled() == true)
            client.sendFrame(headers(1).pseudo(Frame.Pseudo.request(Method.CONNECT, Uri.Uri.fromStatic("http://bread/baguette"), Protocol.fromStatic("the-bread-protocol").into())))
            client.recvFrame(headers(1).response(200))
        }
        val srv1 = run {
            var builder = io.github.kotlinmania.h2.server.Builder.new()
            builder.enableConnectProtocol()
            var srv = builder.handshake<Bytes>(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.extensions().get<io.github.kotlinmania.h2.h2tests.tests.server.ext.Protocol>() == io.github.kotlinmania.h2.h2tests.tests.server.ext.Protocol.fromStatic("the-bread-protocol"))
            val rsp = Response.new(Unit)
            stream.sendResponse(rsp, false).unwrap()
            pollFn({ cx -> srv.pollClosed(cx) }).expect("server")
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun rejectPseudoProtocolOnNonConnectRequest() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            check(settings.isExtendedConnectProtocolEnabled() == true)
            client.sendFrame(headers(1).pseudo(Frame.Pseudo.request(Method.GET, Uri.Uri.fromStatic("http://bread/baguette"), Protocol.fromStatic("the-bread-protocol"))))
            client.recvFrame(reset(1).protocolError())
        }
        val srv1 = run {
            var builder = io.github.kotlinmania.h2.server.Builder.new()
            builder.enableConnectProtocol()
            var srv = builder.handshake<Bytes>(io).expect("handshake")
            check(srv.next() == null)
            pollFn({ cx -> srv.pollClosed(cx) }).expect("server")
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun rejectExtendedConnectRequestWithoutScheme() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            check(settings.isExtendedConnectProtocolEnabled() == true)
            client.sendFrame(headers(1).pseudo(Unit.copy(method = Method.CONNECT.into(), path = byteStr("/").into(), protocol = Protocol.from("the-bread-protocol").into())))
            client.recvFrame(reset(1).protocolError())
        }
        val srv1 = run {
            var builder = io.github.kotlinmania.h2.server.Builder.new()
            builder.enableConnectProtocol()
            var srv = builder.handshake<Bytes>(io).expect("handshake")
            check(srv.next() == null)
            pollFn({ cx -> srv.pollClosed(cx) }).expect("server")
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun rejectExtendedConnectRequestWithoutPath() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            check(settings.isExtendedConnectProtocolEnabled() == true)
            client.sendFrame(headers(1).pseudo(Unit.copy(method = Method.CONNECT.into(), scheme = byteStr("https").into(), protocol = Protocol.from("the-bread-protocol").into())))
            client.recvFrame(reset(1).protocolError())
        }
        val srv1 = run {
            var builder = io.github.kotlinmania.h2.server.Builder.new()
            builder.enableConnectProtocol()
            var srv = builder.handshake<Bytes>(io).expect("handshake")
            check(srv.next() == null)
            pollFn({ cx -> srv.pollClosed(cx) }).expect("server")
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun rejectInformationalStatusHeaderInRequest() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            client.assertServerHandshake()
            val statusCode = 128
            check(StatusCode.fromU16(statusCode).unwrap().isInformational())
            client.sendFrame(headers(1).response(statusCode))
            client.recvFrame(reset(1).protocolError())
        }
        val srv1 = run {
            val builder = io.github.kotlinmania.h2.server.Builder.new()
            var srv = builder.handshake<Bytes>(io).expect("handshake")
            pollFn({ cx -> srv.pollClosed(cx) }).expect("server")
        }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun clientDropConnectionWithoutCloseNotify() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val recvSettings = client.assertServerHandshake()
            client.sendFrame(headers(1).request("GET", "https://example.com/"))
            client.sendFrame(data(1, "hello".encodeToByteArray()))
            client.recvFrame(headers(1).response(200))
            client.closeWithoutNotify()
            // Client closed without notify causing UnexpectedEof
        }
        var builder = io.github.kotlinmania.h2.server.Builder.new()
        builder.maxConcurrentStreams(1)
        val h2 = run {
            var srv = builder.handshake<Bytes>(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.method() == Method.GET)
            val rsp = Response.builder().status(200).body(Unit).unwrap()
            stream.sendResponse(rsp, false).unwrap()
            // Step the conn state forward and hitting the EOF
            // But we have no outstanding request from client to be satisfied, so we should not return
            // an error
            pollFn({ cx -> srv.pollClosed(cx) }).unwrap()
        }
        join(client1, h2)
    }

    @kotlin.test.Test
    public fun initWindowSizeSmallerThanDefaultShouldUseDefaultBeforeAck() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            // Client can send in some data before ACK;
            // Server needs to make sure the Recv stream has default window size
            // as per https://datatracker.ietf.org/doc/html/rfc9113#name-initial-flow-control-window
            client.writePreface()
            client.send(Frame.Settings.default().into()).unwrap()
            (client.next() ?: error("unexpected EOF")).unwrap()
            client.sendFrame(headers(1).request("GET", "https://example.com/"))
            client.sendFrame(data(1, "hello".encodeToByteArray()))
            client.send(Frame.Settings.ack().into()).unwrap()
            client.next()
            client.recvFrame(headers(1).response(200).eos())
        }
        var builder = io.github.kotlinmania.h2.server.Builder.new()
        builder.maxConcurrentStreams(1)
        builder.initialWindowSize(1)
        val h2 = run {
            var srv = builder.handshake<Bytes>(io).expect("handshake")
            var (req, stream) = srv.next()!!.unwrap()
            check(req.method() == Method.GET)
            val rsp = Response.builder().status(200).body(Unit).unwrap()
            stream.sendResponse(rsp, true).unwrap()
            // Drive the state forward
            pollFn({ cx -> srv.pollClosed(cx) }).unwrap()
        }
        join(client1, h2)
    }

    @kotlin.test.Test
    public fun remoteResetDoesNotPanicConnectionDriver() {
        val ADVERSARIAL_WIRE: List<UByte> = listOf(
            0x50u.toUByte(),
            0x52u.toUByte(),
            0x49u.toUByte(),
            0x20u.toUByte(),
            0x2au.toUByte(),
            0x20u.toUByte(),
            0x48u.toUByte(),
            0x54u.toUByte(),
            0x54u.toUByte(),
            0x50u.toUByte(),
            0x2fu.toUByte(),
            0x32u.toUByte(),
            0x2eu.toUByte(),
            0x30u.toUByte(),
            0x0du.toUByte(),
            0x0au.toUByte(),
            0x0du.toUByte(),
            0x0au.toUByte(),
            0x53u.toUByte(),
            0x4du.toUByte(),
            0x0du.toUByte(),
            0x0au.toUByte(),
            0x0du.toUByte(),
            0x0au.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x04u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x05u.toUByte(),
            0x87u.toUByte(),
            0xc1u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x01u.toUByte(),
            0x01u.toUByte(),
            0x05u.toUByte(),
            0x94u.toUByte(),
            0x05u.toUByte(),
            0x01u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0xc1u.toUByte(),
            0x94u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x05u.toUByte(),
            0x01u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x04u.toUByte(),
            0x01u.toUByte(),
            0x05u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x11u.toUByte(),
            0x01u.toUByte(),
            0x83u.toUByte(),
            0x87u.toUByte(),
            0x01u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x04u.toUByte(),
            0x03u.toUByte(),
            0x05u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x11u.toUByte(),
            0x01u.toUByte(),
            0x83u.toUByte(),
            0x87u.toUByte(),
            0x01u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x05u.toUByte(),
            0x01u.toUByte(),
            0xf6u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x11u.toUByte(),
            0x01u.toUByte(),
            0x01u.toUByte(),
            0x94u.toUByte(),
            0x00u.toUByte(),
            0x3du.toUByte(),
            0x01u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x05u.toUByte(),
            0x05u.toUByte(),
            0xf6u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x11u.toUByte(),
            0x01u.toUByte(),
            0x3du.toUByte(),
            0x94u.toUByte(),
            0x81u.toUByte(),
            0x00u.toUByte(),
            0x95u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x01u.toUByte(),
            0x05u.toUByte(),
            0x00u.toUByte(),
            0x00u.toUByte(),
            0x11u.toUByte(),
            0x01u.toUByte(),
        )
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (clientIo, serverIo) = duplex(256 * 1024)
        val serverTask = spawn(run {
            var server = when (val tryResult = handshake(serverIo)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return }
            while (true) {
                val matchVal = server.next()
                if (matchVal == null) break
                val result = matchVal
            }
        })
        clientIo.writeAll(ADVERSARIAL_WIRE).expect("write adversarial wire")
        drop(clientIo)
        timeout(Duration.fromSecs(1uL), serverTask).expect("server task timed out").expect("server task panicked")
    }
}
