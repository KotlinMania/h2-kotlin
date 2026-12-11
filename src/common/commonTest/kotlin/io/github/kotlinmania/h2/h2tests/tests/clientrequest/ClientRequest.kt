// port-lint: tests tests/client_request.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2.h2tests.tests.clientrequest

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.frame.DEFAULT_INITIAL_WINDOW_SIZE
import io.github.kotlinmania.frame.DEFAULT_MAX_FRAME_SIZE
import io.github.kotlinmania.frame.Frame
import io.github.kotlinmania.frame.Headers
import io.github.kotlinmania.frame.Reset
import io.github.kotlinmania.frame.Settings
import io.github.kotlinmania.futures.StreamExt
import io.github.kotlinmania.futures.future.Either
import io.github.kotlinmania.futures.future.Join
import io.github.kotlinmania.futures.future.Ready
import io.github.kotlinmania.futures.stream.FuturesUnordered
import io.github.kotlinmania.futures.task.noopWaker
import io.github.kotlinmania.h2.Reason
import io.github.kotlinmania.h2.frames.Data
import io.github.kotlinmania.h2.h2support.src.assert.assertDefaultSettings
import io.github.kotlinmania.h2.h2support.src.assert.assertFrameEq
import io.github.kotlinmania.h2.h2support.src.assert.assertGoAway
import io.github.kotlinmania.h2.h2support.src.assert.assertSettings
import io.github.kotlinmania.h2.h2support.src.frames.Mock
import io.github.kotlinmania.h2.h2support.src.frames.data
import io.github.kotlinmania.h2.h2support.src.frames.enableConnectProtocol
import io.github.kotlinmania.h2.h2support.src.frames.eos
import io.github.kotlinmania.h2.h2support.src.frames.field
import io.github.kotlinmania.h2.h2support.src.frames.fields
import io.github.kotlinmania.h2.h2support.src.frames.headerTableSize
import io.github.kotlinmania.h2.h2support.src.frames.headers
import io.github.kotlinmania.h2.h2support.src.frames.intoParts
import io.github.kotlinmania.h2.h2support.src.frames.maxConcurrentStreams
import io.github.kotlinmania.h2.h2support.src.frames.maxHeaderListSize
import io.github.kotlinmania.h2.h2support.src.frames.method
import io.github.kotlinmania.h2.h2support.src.frames.protocolError
import io.github.kotlinmania.h2.h2support.src.frames.pseudo
import io.github.kotlinmania.h2.h2support.src.frames.reason
import io.github.kotlinmania.h2.h2support.src.frames.refused
import io.github.kotlinmania.h2.h2support.src.frames.request
import io.github.kotlinmania.h2.h2support.src.frames.reset
import io.github.kotlinmania.h2.h2support.src.frames.response
import io.github.kotlinmania.h2.h2support.src.frames.scheme
import io.github.kotlinmania.h2.h2support.src.frames.settings
import io.github.kotlinmania.h2.h2support.src.frames.settingsAck
import io.github.kotlinmania.h2.h2support.src.frames.status
import io.github.kotlinmania.h2.h2support.src.frames.streamClosed
import io.github.kotlinmania.h2.h2support.src.frames.windowUpdate
import io.github.kotlinmania.h2.h2support.src.futureext.join
import io.github.kotlinmania.h2.h2support.src.futureext.select
import io.github.kotlinmania.h2.h2support.src.mock.idleMs
import io.github.kotlinmania.h2.h2support.src.traceInit
import io.github.kotlinmania.h2.h2tests.tests.goaway.goAway
import io.github.kotlinmania.h2.util.ByteStr
import io.github.kotlinmania.h2support.prelude.*
import io.github.kotlinmania.http.request.builder
import io.github.kotlinmania.http.request.connect
import io.github.kotlinmania.http.request.get
import io.github.kotlinmania.mockio.Builder
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.spawn
import io.github.kotlinmania.tokio.sync.oneshot.channel
import io.github.kotlinmania.tokio.time.sleep
import io.github.kotlinmania.tokio.time.timeout
import io.github.kotlinmania.tracing.info
import io.github.kotlinmania.tracing.trace
import io.github.kotlinmania.uri.Authority
import io.github.kotlinmania.uri.Parts
import io.github.kotlinmania.uri.PathAndQuery
import io.github.kotlinmania.uri.Scheme
import io.github.kotlinmania.uri.Uri

public val SETTINGS: List<UByte> = listOf(0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 4u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte())

public val SETTINGS_ACK: List<UByte> = listOf(0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 4u.toUByte(), 1u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte())

public interface MockH2<T> {
    public fun handshake(): T
}

public fun Builder.handshake(): Builder =
    this
        .write("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".encodeToByteArray())
        .write(SETTINGS)
        .read(SETTINGS)
        .read(SETTINGS_ACK)

public class ClientRequestTests {
    @kotlin.test.Test
    public fun handshake() {
        traceInit()
        val mock =
            Builder
                .new()
                .handshake()
                .write(SETTINGS_ACK)
                .build()
        val (client, h2) = io.github.kotlinmania.client.handshake(mock)
        trace("hands have been shook")
        // At this point, the connection should be closed
        h2.unwrap()
    }

    @kotlin.test.Test
    public fun clientOtherThread() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                spawn(run {
                    val request =
                        Request
                            .builder()
                            .uri("https://http2.akamai.com/")
                            .body(Unit)
                            .unwrap()
                    client.sendRequest(request, true).unwrap().first.expect("request")
                })
                h2.expect("h2")
            }
        join(srv1, h21)
    }

    @kotlin.test.Test
    public fun recvInvalidServerStreamId() {
        traceInit()
        val mock =
            Builder
                .new()
                .handshake()
                .write(listOf(0, 0, 0x10, 1, 5, 0, 0, 0, 1, 0x82, 0x87, 0x41, 0x8B, 0x9D, 0x29, 0xAC, 0x4B, 0x8F, 0xA8, 0xE9, 0x19, 0x97, 0x21, 0xE9, 0x84))
                .write(SETTINGS_ACK)
                .read(listOf(0, 0, 1, 1, 5, 0, 0, 0, 2, 137))
                .write(listOf(0, 0, 8, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1))
                .build()
        var (client, h2) = io.github.kotlinmania.client.handshake(mock)
        // Send the request
        val request =
            Request
                .builder()
                .uri("https://http2.akamai.com/")
                .body(Unit)
                .unwrap()
        info("sending request")
        val (response, _) = client.sendRequest(request, true).unwrap()
        // The connection errors
        check(h2.isErr())
        // The stream errors
        check(response.isErr())
    }

    @kotlin.test.Test
    public fun requestStreamIdOverflows() {
        traceInit()
        var (io, srv) = Mock.new()
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.Builder.new().initialStreamId(UInt.MAX_VALUE shr 1).handshake<Bytes>(io).unwrap()
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                // first request is allowed
                val (response, _) = client.sendRequest(request, true).unwrap()
                h2.drive(response).unwrap()
                val request1 =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                // second cannot use the next stream id, it's over
                val pollErr = pollFn({ cx -> client.pollReady(cx) }).unwrapErr()
                check(pollErr.toString() == "user error: stream ID overflowed")
                val err = client.sendRequest(request1, true).unwrapErr()
                check(err.toString() == "user error: stream ID overflowed")
                h2.unwrap()
            }
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(UInt.MAX_VALUE shr 1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(UInt.MAX_VALUE shr 1).response(200).eos())
                idleMs(10uL)
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun clientBuilderMaxConcurrentStreams() {
        traceInit()
        var (io, srv) = Mock.new()
        val settings = Settings.default()
        settings.setMaxConcurrentStreams(1)
        val srv1 =
            run {
                val rcvdSettings = srv.assertClientHandshake()
                assertFrameEq(settings, rcvdSettings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
            }
        val builder = io.github.kotlinmania.client.Builder.new()
        builder.maxConcurrentStreams(1)
        val h21 =
            run {
                var (client, h2) = builder.handshake<Bytes>(io).unwrap()
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                h2.drive(response).unwrap()
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun requestOverMaxConcurrentStreamsErrors() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshakeWithSettings(settings().maxConcurrentStreams(1u))
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
                srv.recvFrame(headers(3).request("POST", "https://example.com/"))
                srv.sendFrame(headers(3).response(200))
                srv.recvFrame(Data(3, "hello").eos())
                srv.sendFrame(Data(3, "").eos())
                srv.recvFrame(headers(5).request("POST", "https://example.com/"))
                srv.sendFrame(headers(5).response(200))
                srv.recvFrame(Data(5, "hello").eos())
                srv.sendFrame(Data(5, "").eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                // we send a simple req here just to drive the connection so we can
                // receive the server settings.
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                // first request is allowed
                val (response, _) = client.sendRequest(request, true).unwrap()
                h2.drive(response).unwrap()
                val request1 =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                // first request is allowed
                var (resp1, stream1) = client.sendRequest(request1, false).unwrap()
                // as long as we let the connection internals tick
                client = h2.drive(client.ready()).unwrap()
                val request2 =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                // second request is put into pendingOpen
                var (resp2, stream2) = client.sendRequest(request2, false).unwrap()
                val request3 =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                val waker = noopWaker()
                val cx = Context.fromWaker(waker)
                // third stream is over max concurrent
                check(!client.pollReady(cx).isReady())
                val err = client.sendRequest(request3, true).unwrapErr()
                check(err.toString() == "user error: rejected")
                stream1.sendData("hello", true).expect("req send_data")
                h2.drive(
                    run {
                        resp1.expect("req")
                        stream2.sendData("hello", true).expect("req2 send_data")
                    },
                )
                Join(h2.unwrap(), resp2.unwrap())
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun recvDecrementMaxConcurrentStreamsWhenRequestsQueued() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
                srv.pingPong(UByteArray(8) { 0u.toUByte() })
                // limit this server later in life
                srv.sendFrame(settings().maxConcurrentStreams(1u))
                srv.recvFrame(settingsAck())
                srv.recvFrame(headers(3).request("POST", "https://example.com/").eos())
                srv.pingPong(UByteArray(8) { 1u.toUByte() })
                srv.sendFrame(headers(3).response(200).eos())
                srv.recvFrame(headers(5).request("POST", "https://example.com/").eos())
                srv.sendFrame(headers(5).response(200).eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                // we send a simple req here just to drive the connection so we can
                // receive the server settings.
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                // first request is allowed
                val (response, _) = client.sendRequest(request, true).unwrap()
                h2.drive(response).unwrap()
                val request1 =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                // first request is allowed
                val (resp1, _) = client.sendRequest(request1, true).unwrap()
                val request2 =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                // second request is put into pendingOpen
                val (resp2, _) = client.sendRequest(request2, true).unwrap()
                h2.drive(
                    run {
                        resp1.expect("req")
                    },
                )
                Join(h2.unwrap(), resp2.unwrap())
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun sendRequestPollReadyWhenConnectionError() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshakeWithSettings(settings().maxConcurrentStreams(1u))
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
                srv.recvFrame(headers(3).request("POST", "https://example.com/").eos())
                srv.sendFrame(headers(8).response(200).eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                // we send a simple req here just to drive the connection so we can
                // receive the server settings.
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                // first request is allowed
                val (response, _) = client.sendRequest(request, true).unwrap()
                h2.drive(response).unwrap()
                val request1 =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                // first request is allowed
                val (resp1, _) = client.sendRequest(request1, true).unwrap()
                // as long as we let the connection internals tick
                client = h2.drive(client.ready()).unwrap()
                val request2 =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                // second request is put into pendingOpen
                val (resp2, _) = client.sendRequest(request2, true).unwrap()
                // third stream is over max concurrent
                val untilReady =
                    run {
                        pollFn({ cx -> client.pollReady(cx) }).expectErr("client poll_ready")
                    }
                // a FuturesUnordered is used on purpose!
                //
                // We don't want a join, since any of the other futures notifying
                // will make the untilReady future polled again, but we are
                // specifically testing that untilReady gets notified on its own.
                val unordered = FuturesUnordered.new()
                unordered.push(Box.pin(untilReady))
                unordered.push(
                    Box.pin(run {
                        h2.expectErr("client conn")
                    }),
                )
                unordered.push(
                    Box.pin(run {
                        resp1.expectErr("req1")
                    }),
                )
                unordered.push(
                    Box.pin(run {
                        resp2.expectErr("req2")
                    }),
                )
                while (unordered.next() != null) {}
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun sendResetNotifiesRecvStream() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                srv.sendFrame(headers(1).response(200))
                srv.recvFrame(reset(1).refused())
                srv.recvFrame(goAway(0))
                srv.recvEof()
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                // first request is allowed
                var (resp1, tx) = client.sendRequest(request, false).unwrap()
                val res = conn.drive(resp1).unwrap()
                val tx1 =
                    run {
                        tx.sendReset(Reason.REFUSED_STREAM)
                    }
                val rx =
                    run {
                        val body = res.intoBody()
                        val err = body.next()!!.expectErr("RecvBody")
                        check(err.toString() == "stream error sent by user: refused stream before processing any application logic")
                    }
                // a FuturesUnordered is used on purpose!
                //
                // We don't want a join, since any of the other futures notifying
                // will make the rx future polled again, but we are
                // specifically testing that rx gets notified on its own.
                val unordered = FuturesUnordered.new()
                unordered.push(Box.pin(rx))
                unordered.push(Box.pin(tx1))
                conn.drive(unordered.forEach(ready))
                drop(client)
                // now let client gracefully goaway
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun http11RequestWithoutSchemeOrAuthority() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(
                    headers(1)
                        .request("GET", "/")
                        .scheme("http")
                        .eos(),
                )
                srv.sendFrame(headers(1).response(200).eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                // HTTP_11 request with just :path is allowed
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("/")
                        .body(Unit)
                        .unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                h2.drive(response).unwrap()
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun http2RequestWithoutSchemeOrAuthority() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                // HTTP_2 with only a :path is illegal, so this request should
                // be rejected as a user error.
                val request =
                    Request
                        .builder()
                        .version(Version.HTTP_2)
                        .method(Method.GET)
                        .uri("/")
                        .body(Unit)
                        .unwrap()
                client.sendRequest(request, true).expectErr("should be UserError")
                h2.expect("h2")
                drop(client)
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun http2ConnectRequestOmitSchemeAndPathFields() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).pseudo(Default.default().copy(method = Method.CONNECT.into(), authority = ByteStr("tunnel.example.com:8443").into())).eos())
                srv.sendFrame(headers(1).response(200).eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                // In HTTP_2 CONNECT request the ":scheme" and ":path" pseudo-header fields MUST be omitted.
                val request =
                    Request
                        .builder()
                        .version(Version.HTTP_2)
                        .method(Method.CONNECT)
                        .uri("https://tunnel.example.com:8443/")
                        .body(Unit)
                        .unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                h2.drive(response).unwrap()
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun requestWithH1Version() {}

    @kotlin.test.Test
    public fun requestWithConnectionHeaders() {
        traceInit()
        var (io, srv) = Mock.new()
        // can't assert full handshake, since client never sends a request, and
        // thus never bothers to ack the settings...
        val srv1 =
            run {
                srv.readPreface().unwrap()
                srv.recvFrame(settings())
                // goaway is required to make sure the connection closes because
                // of no active streams
                srv.recvFrame(goAway(0))
            }
        val headers = Vec.from(listOf(Pair("connection", "foo"), Pair("keep-alive", "5"), Pair("proxy-connection", "bar"), Pair("transfer-encoding", "chunked"), Pair("upgrade", "HTTP/2"), Pair("te", "boom")), NativeHandleTypeLayout<Pair<String, String>>())
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.handshake(io)
                for ((name, value) in headers) {
                    val req =
                        Request
                            .builder()
                            .uri("https://http2.akamai.com/")
                            .header(name, value)
                            .body(Unit)
                            .unwrap()
                    val err = client.sendRequest(req, true).expectErr(name)
                    check(err.toString() == "user error: malformed headers")
                }
                drop(client)
                conn.unwrap()
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun connectionCloseNotifiesResponseFuture() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                // don't send any response, just close
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.handshake(io)
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req =
                    run {
                        val res = client.sendRequest(request, true).expect("send_request1").first
                        val err = res.expectErr("response")
                        check(err.toString() == "stream closed because of a broken pipe")
                    }
                Join(conn.expect("conn"), req)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun connectionCloseNotifiesClientPollReady() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.handshake(io)
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req =
                    run {
                        val res = client.sendRequest(request, true).expect("send_request1").first
                        val err = res.expectErr("response")
                        check(err.toString() == "stream closed because of a broken pipe")
                    }
                conn.drive(req)
                val err1 = pollFn({ cx -> client.pollReady(cx) }).expectErr("poll_ready")
                check(err1.toString() == "connection closed because of a broken pipe")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun sendingRequestOnClosedConnection() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
                // a bad frame!
                srv.sendFrame(headers(0).response(200).eos())
            }
        val h22 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                // first request works
                val req =
                    Box.pin(run {
                        client.sendRequest(request, true).expect("send_request1").first.expect("response1")
                    })
                // after finish request1, there should be a conn error
                val h21 =
                    Box.pin(run {
                        h2.expectErr("h2 error")
                    })
                when (val matchVal = select(h21, req)) {
                    is Either.Left -> {
                        val req1 = matchVal.value.second
                        req1
                    }
                    is Either.Right -> error("Shouldn't happen")
                }
                val pollErr = pollFn({ cx -> client.pollReady(cx) }).unwrapErr()
                val msg = "connection error detected: unspecific protocol error detected"
                check(pollErr.toString() == msg)
                val request1 =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val sendErr = client.sendRequest(request1, true).unwrapErr()
                check(sendErr.toString() == msg)
            }
        Join(srv1, h22)
    }

    @kotlin.test.Test
    public fun responseMissingStatus() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                srv.assertClientHandshake()
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).eos())
                srv.recvFrame(headers(3).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(3).response(103))
                srv.sendFrame(headers(3).field("server", "test"))
                srv.recvFrame(reset(3).protocolError())
                srv.recvFrame(headers(5).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(5).response(204).eos())
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.handshake(io)
                val request = Request.get("https://example.com/").body(Unit).unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                val err = conn.drive(response).expectErr("stream 1: empty response without :status")
                check(err.isReset())
                check(err.reason() == Reason.PROTOCOL_ERROR)
                val request1 = Request.get("https://example.com/").body(Unit).unwrap()
                val (response1, _) = client.sendRequest(request1, true).unwrap()
                val err1 = conn.drive(response1).expectErr("stream 3: final response without :status after 103")
                check(err1.isReset())
                check(err1.reason() == Reason.PROTOCOL_ERROR)
                val request2 = Request.get("https://example.com/").body(Unit).unwrap()
                val (response2, _) = client.sendRequest(request2, true).unwrap()
                check(conn.drive(response2).unwrap().status() == 204)
            }
        timeout(Duration.fromSecs(5uL), Join(srv1, client1)).expect("response_missing_status timed out")
    }

    @kotlin.test.Test
    public fun recvTooBigHeaders() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertFrameEq(settings, settings().maxHeaderListSize(40u))
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.recvFrame(headers(3).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
                srv.sendFrame(headers(3).response(200))
                // no reset for 1, since it's closed anyway
                // but reset for 3, since server hasn't closed stream
                srv.recvFrame(reset(3).protocolError())
                idleMs(10uL)
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.Builder.new().maxHeaderListSize(40).handshake<Bytes>(io).expect("handshake")
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req1 = client.sendRequest(request, true)
                // Spawn tasks to ensure that the error wakes up tasks that are blocked
                // waiting for a response.
                val req11 =
                    run {
                        val err = req1.expect("send_request").first.expectErr("response1")
                        check(err.reason() == Reason.PROTOCOL_ERROR)
                    }
                val request1 =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                val req2 = client.sendRequest(request1, true)
                val req21 =
                    run {
                        val err1 = req2.expect("send_request").first.expectErr("response2")
                        check(err1.reason() == Reason.PROTOCOL_ERROR)
                    }
                conn.drive(Join(req11, req21))
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun pendingSendRequestGetsResetByPeerProperly() {
        traceInit()
        var (io, srv) = Mock.new()
        val payload = Bytes.from(Vec.fromElem(0u.toUByte(), (DEFAULT_INITIAL_WINDOW_SIZE * 2).toInt(), PrimitiveLayouts.U8))
        val maxFrameSize = DEFAULT_MAX_FRAME_SIZE.toInt()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/"))
                // Note that we can only send up to ~4 frames of data by default
                srv.recvFrame(Data(1, payload[0 until maxFrameSize]))
                srv.recvFrame(Data(1, payload[maxFrameSize until (maxFrameSize * 2)]))
                srv.recvFrame(Data(1, payload[(maxFrameSize * 2) until (maxFrameSize * 3)]))
                srv.recvFrame(Data(1, payload[(maxFrameSize * 3) until (maxFrameSize * 4 - 1)]))
                idleMs(100uL)
                srv.sendFrame(reset(1).refused())
                // Because all active requests are finished, connection should shutdown
                // and send a GO_AWAY frame. If the reset stream is bugged (and doesn't
                // count towards concurrency limit), then connection will not send
                // a GO_AWAY and this test will fail.
                srv.recvFrame(goAway(0))
                drop(srv)
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.Builder.new().handshake<Bytes>(io).expect("handshake")
                val request =
                    Request
                        .builder()
                        .uri("https://http2.akamai.com/")
                        .body(Unit)
                        .unwrap()
                var (response, stream) = client.sendRequest(request, false).expect("send_request")
                val response1 =
                    run {
                        val err = response.expectErr("response")
                        check(err.reason() == Reason.REFUSED_STREAM)
                    }
                // Send the data
                stream.sendData(payload.clone(), true).unwrap()
                conn.drive(response1)
                drop(client)
                drop(stream)
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun requestWithoutPath() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "http://example.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.handshake(io)
                // Note the lack of trailing slash.
                val request = Request.get("http://example.com").body(Unit).unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                conn.drive(response).unwrap()
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun requestOptionsWithStar() {
        traceInit()
        var (io, srv) = Mock.new()
        // Note the lack of trailing slash.
        val uri =
            Uri
                .fromParts(run {
                    val parts = Parts.default()
                    parts.scheme = Scheme.HTTP
                    parts.authority = Authority.fromStatic("example.com")
                    parts.pathAndQuery = PathAndQuery.fromStatic("*")
                    parts
                })
                .unwrap()
        val uriClone = uri.clone()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("OPTIONS", uriClone).eos())
                srv.sendFrame(headers(1).response(200).eos())
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.handshake(io)
                val request =
                    Request
                        .builder()
                        .method(Method.OPTIONS)
                        .uri(uri)
                        .body(Unit)
                        .unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                conn.drive(response).unwrap()
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun notifyOnSendCapacity() {
        traceInit()
        var (io, srv) = Mock.new()
        val (doneTx, doneRx) = channel()
        val (tx, rx) = channel()
        val settings = Settings.default()
        settings.setMaxConcurrentStreams(1)
        val srv1 =
            run {
                val settings1 = srv.assertClientHandshakeWithSettings(settings)
                // This is the ACK
                assertDefaultSettings(settings1)
                tx.send(Unit).unwrap()
                srv.recvFrame(headers(1).request("GET", "https://www.example.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
                srv.recvFrame(headers(3).request("GET", "https://www.example.com/").eos())
                srv.sendFrame(headers(3).response(200).eos())
                srv.recvFrame(headers(5).request("GET", "https://www.example.com/").eos())
                srv.sendFrame(headers(5).response(200).eos())
                // Don't close the connection until the client is done doing its
                // checks.
                doneRx.unwrap()
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.handshake(io)
                spawn(run {
                    rx.unwrap()
                    val responses = Vec.new()
                    for (unused in 0 until 3) {
                        // Wait for capacity. If the client is **not** notified,
                        // this hangs.
                        pollFn({ cx -> client.pollReady(cx) }).unwrap()
                        val request =
                            Request
                                .builder()
                                .uri("https://www.example.com/")
                                .body(Unit)
                                .unwrap()
                        val response = client.sendRequest(request, true).unwrap().first
                        responses.push(response)
                    }
                    for (response1 in responses) {
                        val response2 = response1.unwrap()
                        check(response2.status() == StatusCode.OK)
                    }
                    pollFn({ cx -> client.pollReady(cx) }).unwrap()
                    doneTx.send(Unit).unwrap()
                })
                conn.expect("h2")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun sendStreamPollReset() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                srv.sendFrame(reset(1).refused())
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.Builder.new().handshake<Bytes>(io).expect("handshake")
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                var (response, tx) = client.sendRequest(request, false).unwrap()
                val reason = conn.drive(pollFn({ cx -> tx.pollReset(cx) })).unwrap()
                check(reason == Reason.REFUSED_STREAM)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun dropPendingOpen() {
        fun request(): Request<Unit> =
            Request
                .builder()
                .uri("https://www.example.com/")
                .body(Unit)
                .unwrap()
        traceInit()
        var (io, srv) = Mock.new()
        val (initTx, initRx) = channel()
        val (triggerGoAwayTx, triggerGoAwayRx) = channel()
        val (sentGoAwayTx, sentGoAwayRx) = channel()
        val (dropTx, dropRx) = channel()
        val settings = Settings.default()
        settings.setMaxConcurrentStreams(2)
        val srv1 =
            run {
                val settings1 = srv.assertClientHandshakeWithSettings(settings)
                // This is the ACK
                assertDefaultSettings(settings1)
                initTx.send(Unit).unwrap()
                srv.recvFrame(headers(1).request("GET", "https://www.example.com/"))
                srv.recvFrame(headers(3).request("GET", "https://www.example.com/").eos())
                triggerGoAwayRx.unwrap()
                srv.sendFrame(goAway(3))
                sentGoAwayTx.send(Unit).unwrap()
                dropRx.unwrap()
                srv.sendFrame(headers(3).response(200).eos())
                srv.recvFrame(Data(1, Vec.new<UByte>(PrimitiveLayouts.U8)).eos())
                srv.sendFrame(headers(1).response(200).eos())
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.Builder.new().maxConcurrentResetStreams(0).handshake<Bytes>(io).expect("handshake")
                val f =
                    run {
                        initRx.expect("init_rx")
                        // Fill up the concurrent stream limit.
                        pollFn({ cx -> client.pollReady(cx) }).unwrap()
                        val response1 = client.sendRequest(request(), false).unwrap()
                        pollFn({ cx -> client.pollReady(cx) }).unwrap()
                        val response2 = client.sendRequest(request(), true).unwrap()
                        pollFn({ cx -> client.pollReady(cx) }).unwrap()
                        val response3 = client.sendRequest(request(), true).unwrap()
                        // Trigger a GOAWAY frame to invalidate our third request.
                        triggerGoAwayTx.send(Unit).unwrap()
                        sentGoAwayRx.expect("sent_go_away_rx")
                        // Now drop all the references to that stream.
                        drop(response3)
                        drop(client)
                        dropTx.send(Unit).unwrap()
                        // Complete the second request, freeing up a stream.
                        response2.first.expect("resp2")
                        response1.second.sendData(Unit, true).unwrap()
                        response1.first.expect("resp1")
                    }
                Join(run {
                    conn.expect("h2")
                }, f)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun malformedResponseHeadersDontUnlinkStream() {
        fun request(): Request<Unit> =
            Request
                .builder()
                .uri("http://example.com/")
                .body(Unit)
                .unwrap()
        traceInit()
        var (io, srv) = Mock.new()
        val (dropTx, dropRx) = channel()
        val (queuedTx, queuedRx) = channel()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "http://example.com/"))
                srv.recvFrame(headers(3).request("GET", "http://example.com/"))
                srv.recvFrame(headers(5).request("GET", "http://example.com/"))
                dropTx.send(Unit).unwrap()
                queuedRx.unwrap()
                srv.sendBytes(listOf(0u.toUByte(), 0u.toUByte(), 2u.toUByte(), 1u.toUByte(), 5u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 3u.toUByte(), 144u.toUByte(), 135u.toUByte()))
            }
        val client1 =
            run {
                var (client, conn) = io.github.kotlinmania.client.Builder.new().handshake<Bytes>(io).expect("handshake")
                var (req1, send1) = client.sendRequest(request(), false).unwrap()
                // Use up most of the connection window.
                send1.sendData(Vec.fromElem(0, 65534).into(), true).unwrap()
                var (req2, send2) = client.sendRequest(request(), false).unwrap()
                var (req3, send3) = client.sendRequest(request(), false).unwrap()
                val f =
                    run {
                        dropRx.unwrap()
                        // Use up the remainder of the connection window.
                        send2.sendData(Vec.fromElem(0, 2).into(), true).unwrap()
                        // Queue up for more connection window.
                        send3.sendData(Vec.fromElem(0, 1).into(), true).unwrap()
                        queuedTx.send(Unit).unwrap()
                        drop(Pair(req2, req3))
                    }
                Join(conn.expect("h2"), f)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun allowEmptyDataForHead() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("HEAD", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200).field("content-length", 100))
                srv.sendFrame(Data(1, "").eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.Builder.new().handshake<Bytes>(io).unwrap()
                spawn(run {
                    h2.expect("connection failed")
                })
                val request =
                    Request
                        .builder()
                        .method(Method.HEAD)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                var (_, body) = response.unwrap().intoParts()
                check(body.data().unwrap().unwrap() == "")
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun rejectNoneZeroContentLengthHeaderWithEndStream() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(
                    headers(1)
                        .response(200)
                        .field("content-length", 100)
                        .eos(),
                )
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.Builder.new().handshake<Bytes>(io).unwrap()
                spawn(run {
                    h2.expect("connection failed")
                })
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                response.unwrapErr()
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun validateMultipleContentLengthHeaders() {
        traceInit()
        for (method in listOf("GET", "HEAD")) {
            for ((values, valid) in listOf(
                Pair(listOf("2", "2", "2"), true),
                Pair(listOf("2", "02", "002"), true),
                Pair(listOf("2", "3", "2"), false),
                Pair(listOf("2", "2", "3"), false),
                Pair(listOf("2", "2", "invalid"), false),
                Pair(listOf("2", "2", "18446744073709551616"), false),
            )) {
                var (io, srv) = Mock.new()
                val srv1 =
                    run {
                        srv.assertClientHandshake()
                        srv.recvFrame(headers(1).request(method, "https://example.com/").eos())
                        val fields = HeaderMap.new()
                        for (value in values) {
                            fields.append("content-length", value.parse().unwrap())
                        }
                        srv.sendFrame(headers(1).response(200).fields(fields))
                        if (valid) {
                            val body =
                                if (method == "HEAD") {
                                    ""
                                } else {
                                    "ok"
                                }
                            srv.sendFrame(Data(1, body).eos())
                        } else {
                            srv.recvFrame(reset(1).protocolError())
                        }
                    }
                val h2 =
                    run {
                        var (client, conn) = io.github.kotlinmania.client.handshake(io)
                        spawn(conn.expect("connection failed"))
                        val request =
                            Request
                                .builder()
                                .method(method)
                                .uri("https://example.com/")
                                .body(Unit)
                                .unwrap()
                        val (response, _) = client.sendRequest(request, true).unwrap()
                        if (valid) {
                            val body1 = response.unwrap().intoBody()
                            val expected =
                                if (method == "HEAD") {
                                    ""
                                } else {
                                    "ok"
                                }
                            check(body1.data().unwrap().unwrap() == expected)
                            check(body1.data() == null)
                        } else {
                            check(response.unwrapErr().reason() == Reason.PROTOCOL_ERROR)
                        }
                    }
                Join(srv1, h2)
            }
        }
    }

    @kotlin.test.Test
    public fun earlyHints() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(103))
                srv.sendFrame(headers(1).response(200).field("content-length", 2))
                srv.sendFrame(Data(1, "ok").eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.Builder.new().handshake<Bytes>(io).unwrap()
                spawn(run {
                    h2.expect("connection failed")
                })
                val request =
                    Request
                        .builder()
                        .method(Method.GET)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                var (ha, body) = response.unwrap().intoParts()
                println("$ha")
                check(body.data().unwrap().unwrap() == "ok")
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun informationalWhileLocalStreaming() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("POST", "https://example.com/"))
                srv.sendFrame(headers(1).response(103))
                srv.sendFrame(headers(1).response(200).field("content-length", 2))
                srv.recvFrame(Data(1, "hello").eos())
                srv.sendFrame(Data(1, "ok").eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.Builder.new().handshake<Bytes>(io).unwrap()
                spawn(run {
                    h2.expect("connection failed")
                })
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                // don't EOS stream yet..
                var (response, bodyTx) = client.sendRequest(request, false).unwrap()
                // eventual response is 200, not 103
                val resp = response.expect("response")
                // assertEq(resp.status(), 200);
                // now we can end the stream
                bodyTx.sendData("hello", true).expect("send_data")
                val body = resp.intoBody()
                check(body.data().unwrap().unwrap() == "ok")
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun extendedConnectProtocolDisabledByDefault() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                // we send a simple req here just to drive the connection so we can
                // receive the server settings.
                val request = Request.get("https://example.com/").body(Unit).unwrap()
                // first request is allowed
                val (response, _) = client.sendRequest(request, true).unwrap()
                h2.drive(response).unwrap()
                check(!client.isExtendedConnectProtocolEnabled())
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun extendedConnectProtocolEnabledDuringHandshake() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshakeWithSettings(settings().enableConnectProtocol(1u))
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                // we send a simple req here just to drive the connection so we can
                // receive the server settings.
                val request = Request.get("https://example.com/").body(Unit).unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                h2.drive(response).unwrap()
                check(client.isExtendedConnectProtocolEnabled())
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun invalidConnectProtocolEnabledSetting() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                // Send a settings frame
                srv.send(settings().enableConnectProtocol(2u).into()).unwrap()
                srv.readPreface().unwrap()
                val settings = assertSettings((srv.next() ?: error("unexpected EOF")).unwrap())
                assertDefaultSettings(settings)
                // Send the ACK
                val ack = Settings.ack()
                // Note: Don't unwrap?
                srv.send(ack.into()).unwrap()
                val frame = srv.next()!!.unwrap()
                val goAway = assertGoAway(frame)
                check(goAway.reason() == Reason.PROTOCOL_ERROR)
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                // we send a simple req here just to drive the connection so we can
                // receive the server settings.
                val request = Request.get("https://example.com/").body(Unit).unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                val error = h2.drive(response).unwrapErr()
                check(error.reason() == Reason.PROTOCOL_ERROR)
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun extendedConnectRequest() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshakeWithSettings(settings().enableConnectProtocol(1u))
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).pseudo(Default.default().copy(method = Method.CONNECT.into(), scheme = ByteStr("http").into(), authority = ByteStr("bread").into(), path = ByteStr("/baguette").into(), protocol = Protocol.fromStatic("the-bread-protocol").into())).eos())
                srv.sendFrame(headers(1).response(200).eos())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                val request =
                    Request
                        .connect("http://bread/baguette")
                        .extension(Protocol.from("the-bread-protocol"))
                        .body(Unit)
                        .unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                h2.drive(response).unwrap()
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun rogueServerOddHeaders() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.sendFrame(headers(1))
                srv.recvFrame(goAway(0).protocolError())
            }
        val h21 =
            run {
                val (client, h2) = io.github.kotlinmania.client.handshake(io)
                val err = h2.unwrapErr()
                check(err.isGoAway())
                check(err.reason() == Reason.PROTOCOL_ERROR)
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun rogueServerEvenHeaders() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.sendFrame(headers(2))
                srv.recvFrame(goAway(0).protocolError())
            }
        val h21 =
            run {
                val (client, h2) = io.github.kotlinmania.client.handshake(io)
                val err = h2.unwrapErr()
                check(err.isGoAway())
                check(err.reason() == Reason.PROTOCOL_ERROR)
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun rogueServerReusedHeaders() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://camembert.fromage").eos())
                srv.sendFrame(headers(1).response(200).eos())
                srv.sendFrame(headers(1))
                srv.recvFrame(reset(1).streamClosed())
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                h2.drive(
                    run {
                        val request =
                            Request
                                .builder()
                                .method(Method.GET)
                                .uri("https://camembert.fromage")
                                .body(Unit)
                                .unwrap()
                        client.sendRequest(request, true).unwrap().first.unwrap()
                    },
                )
                h2.unwrap()
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun clientBuilderHeaderTableSize() {
        traceInit()
        var (io, srv) = Mock.new()
        val settings = Settings.default()
        settings.setHeaderTableSize(10000)
        val srv1 =
            run {
                val recvSettings = srv.assertClientHandshake()
                assertFrameEq(recvSettings, settings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                srv.sendFrame(headers(1).response(200).eos())
            }
        val builder = io.github.kotlinmania.client.Builder.new()
        builder.headerTableSize(10000)
        val h21 =
            run {
                var (client, h2) = builder.handshake<Bytes>(io).unwrap()
                val request = Request.get("https://example.com/").body(Unit).unwrap()
                val (response, _) = client.sendRequest(request, true).unwrap()
                h2.drive(response).unwrap()
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun configuredMaxConcurrentSendStreamsAndUpdateItBasedOnEmptySettingsFrame() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                // Send empty SETTINGS frame (no MAX_CONCURRENT_STREAMS is provided)
                srv.sendFrame(settings())
            }
        val h22 =
            run {
                val (client, h2) = io.github.kotlinmania.client.Builder.new().initialMaxSendStreams(2024).handshake<Bytes>(io).unwrap()
                val h21 = Pin(h2)
                // It should be pre-configured value before it receives the initial
                // SETTINGS frame from the server
                check(h21.maxConcurrentSendStreams() == 2024)
                h21.asMut().unwrap()
                // If the server's initial SETTINGS frame does not include
                // MAX_CONCURRENT_STREAMS, this should be updated to usize.Max.
                check(h21.maxConcurrentSendStreams() == Int.MAX_VALUE)
            }
        Join(srv1, h22)
    }

    @kotlin.test.Test
    public fun configuredMaxConcurrentSendStreamsAndUpdateItBasedOnNonEmptySettingsFrame() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                // Send SETTINGS frame with MAX_CONCURRENT_STREAMS set to 42
                srv.sendFrame(settings().maxConcurrentStreams(42u))
            }
        val h22 =
            run {
                val (client, h2) = io.github.kotlinmania.client.Builder.new().initialMaxSendStreams(2024).handshake<Bytes>(io).unwrap()
                val h21 = Pin(h2)
                // It should be pre-configured value before it receives the initial
                // SETTINGS frame from the server
                check(h21.maxConcurrentSendStreams() == 2024)
                h21.asMut().unwrap()
                // Now the client has received the initial SETTINGS frame from the
                // server, which should update the value accordingly
                check(h21.maxConcurrentSendStreams() == 42)
            }
        Join(srv1, h22)
    }

    @kotlin.test.Test
    public fun receiveSettingsFrameTwiceWithSecondOneEmpty() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                // Send the initial SETTINGS frame with MAX_CONCURRENT_STREAMS set to 42
                srv.sendFrame(settings().maxConcurrentStreams(42u))
                // Handle the client's connection preface
                srv.readPreface().unwrap()
                when (val matchVal = srv.next()) {
                    null -> {
                        error("unexpected EOF")
                    }
                    else -> {
                        val frame = matchVal
                        when (val matchVal1 = frame.unwrap()) {
                            is Frame.Settings -> {
                                val ack = Settings.ack()
                                srv.send(ack.into()).unwrap()
                            }
                            else -> {
                                val frame1 = matchVal1
                                error("unexpected frame: $frame1")
                            }
                        }
                    }
                }
                // Should receive the ack for the server's initial SETTINGS frame
                val frame2 = assertSettings(srv.next()!!.unwrap())
                check(frame2.isAck())
                // Send another SETTINGS frame with no MAX_CONCURRENT_STREAMS
                // This should not update the maxConcurrentSendStreams value that
                // the client manages.
                srv.sendFrame(settings())
            }
        val h22 =
            run {
                val (client, h2) = io.github.kotlinmania.client.handshake(io)
                val h21 = Pin(h2)
                check(h21.maxConcurrentSendStreams() == Int.MAX_VALUE)
                h21.asMut().unwrap()
                // Even though the second SETTINGS frame contained no value for
                // MAX_CONCURRENT_STREAMS, update to usize.Max should not happen
                check(h21.maxConcurrentSendStreams() == 42)
            }
        Join(srv1, h22)
    }

    @kotlin.test.Test
    public fun receiveSettingsFrameTwiceWithSecondOneNonEmpty() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                // Send the initial SETTINGS frame with MAX_CONCURRENT_STREAMS set to 42
                srv.sendFrame(settings().maxConcurrentStreams(42u))
                // Handle the client's connection preface
                srv.readPreface().unwrap()
                when (val matchVal = srv.next()) {
                    null -> {
                        error("unexpected EOF")
                    }
                    else -> {
                        val frame = matchVal
                        when (val matchVal1 = frame.unwrap()) {
                            is Frame.Settings -> {
                                val ack = Settings.ack()
                                srv.send(ack.into()).unwrap()
                            }
                            else -> {
                                val frame1 = matchVal1
                                error("unexpected frame: $frame1")
                            }
                        }
                    }
                }
                // Should receive the ack for the server's initial SETTINGS frame
                val frame2 = assertSettings(srv.next()!!.unwrap())
                check(frame2.isAck())
                // Send another SETTINGS frame with no MAX_CONCURRENT_STREAMS
                // This should not update the maxConcurrentSendStreams value that
                // the client manages.
                srv.sendFrame(settings().maxConcurrentStreams(2024u))
            }
        val h22 =
            run {
                val (client, h2) = io.github.kotlinmania.client.handshake(io)
                val h21 = Pin(h2)
                check(h21.maxConcurrentSendStreams() == Int.MAX_VALUE)
                h21.asMut().unwrap()
                // The most-recently advertised value should be used
                check(h21.maxConcurrentSendStreams() == 2024)
            }
        Join(srv1, h22)
    }

    // If the server has not sent a goAway message before dropping the connection
    // make sure the UnexpectedEof error is propogated.
    @kotlin.test.Test
    public fun serverDropConnectionUnexpectedlyReturnUnexpectedEofErr() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.closeWithoutNotify()
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                spawn(run {
                    val request =
                        Request
                            .builder()
                            .uri("https://http2.akamai.com/")
                            .body(Unit)
                            .unwrap()
                    client.sendRequest(request, true).unwrap().first.expect("request")
                })
                val err = h2.expectErr("should receive UnexpectedEof")
                check(err.getIo().expect("should be UnexpectedEof").kind() == ErrorKind.UnexpectedEof)
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun serverDropConnectionAfterGoAway() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(goAway(1))
                sleep(Duration.fromMillis(50uL))
                srv.closeWithoutNotify()
            }
        val h21 =
            run {
                var (client, h2) = io.github.kotlinmania.client.handshake(io)
                spawn(run {
                    val request =
                        Request
                            .builder()
                            .uri("https://http2.akamai.com/")
                            .body(Unit)
                            .unwrap()
                    client.sendRequest(request, true).unwrap().first.expect("request")
                })
                h2.unwrap()
            }
        Join(srv1, h21)
    }

    @kotlin.test.Test
    public fun resetBeforeHeadersReachesPeerWithoutHeaders() {
        // Repro: body future errors immediately and hyper/h2 converts that into a
        // RST_STREAM before the queued HEADERS are ever written, so the peer sees
        // a reset for an idle stream and treats it as a PROTOCOL_ERROR.
        traceInit()
        val (io, srv) = Mock.new()
        // Server task: perform handshake then observe the first frame.
        val srv2 =
            run {
                val srv1 = srv
                val settings = srv1.assertClientHandshake()
                assertDefaultSettings(settings)
                val frame = timeout(Duration.fromSecs(1uL), srv1.next()).expect("timed out waiting for first frame").expect("unexpected EOF").expect("frame error")
                when {
                    frame is Frame.Headers && frame.value.streamId() == StreamId.from(1) -> {
                        val (h) = frame
                        check(h.isEndStream() == false)
                    }
                    frame is Frame.Reset && frame.value.streamId() == StreamId.from(1) -> {
                        val (rst) = frame
                        error("BUG: client sent RST_STREAM before any HEADERS on stream 1; reason=${rst.reason()}")
                    }
                    else -> {
                        val other = frame
                        error("unexpected first frame: $other")
                    }
                }
            }
        // Client task: queue HEADERS, immediately reset, then drive the connection.
        val client2 =
            run {
                val (client, conn) = io.github.kotlinmania.client.handshake(io)
                val req =
                    Request
                        .builder()
                        .method("POST")
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                val client1 = client.ready().expect("poll_ready")
                var (respFut, sendStream) = client1.sendRequest(req, false).unwrap()
                // Simulate body error (reqwest wraps into io.Error.Other) by resetting
                // immediately after the stream is created.
                sendStream.sendReset(Reason.INTERNAL_ERROR)
                // Now start driving the connection so the queued frames get written.
                spawn(run {})
                // Give the connection a moment to flush frames.
                sleep(Duration.fromMillis(10uL))
                drop(sendStream)
            }
        Join(srv2, client2)
    }

    /**
     * RFC 9113 S5.1: "Receiving any frame other than HEADERS or PRIORITY on a
     * stream in [idle] state MUST be treated as a connection error of type
     * PROTOCOL_ERROR."
     */
    @kotlin.test.Test
    public fun frameOnPendingOpenStreamIsConnError() {
        traceInit()
        for (scenario in 0u until 5u.toUByte()) {
            var (io, srv) = Mock.new()
            val srv1 =
                run {
                    val settings = srv.assertClientHandshakeWithSettings(settings().maxConcurrentStreams(1u))
                    assertDefaultSettings(settings)
                    // 3. Receive stream 1 HEADERS.
                    srv.recvFrame(headers(1).request("POST", "https://example.com/").eos())
                    idleMs(50uL)
                    // 4. Send a frame targeting stream 3, whose HEADERS haven't
                    // been transmitted since it's pending. This is illegal.
                    when (scenario) {
                        0u.toUByte() -> {
                            srv.sendFrame(reset(3).reason(Reason.NO_ERROR))
                        }
                        1u.toUByte() -> {
                            srv.sendFrame(reset(3).reason(Reason.CANCEL))
                        }
                        2u.toUByte() -> srv.sendFrame(windowUpdate(3, 1024u))
                        3u.toUByte() -> srv.sendFrame(headers(3).response(200).eos())
                        4u.toUByte() -> srv.sendFrame(Data(3, "hello".encodeToByteArray().map { it.toUByte() }))
                        else -> error("unreachable")
                    }
                    // 5. Client responds with GOAWAY(PROTOCOL_ERROR).
                    srv.recvFrame(goAway(0).protocolError())
                }
            val client1 =
                run {
                    var (client, conn) = io.github.kotlinmania.client.Builder.new().initialMaxSendStreams(1).handshake<Bytes>(io).unwrap()
                    // 1. Stream 1 fills the concurrent slot
                    val request =
                        Request
                            .builder()
                            .method(Method.POST)
                            .uri("https://example.com/")
                            .body(Unit)
                            .unwrap()
                    val (resp1, _) = client.sendRequest(request, true).unwrap()
                    client = conn.drive(client.ready()).unwrap()
                    // 2. Stream 3 is queued
                    val request1 =
                        Request
                            .builder()
                            .method(Method.POST)
                            .uri("https://example.com/")
                            .body(Unit)
                            .unwrap()
                    val (resp3, _) = client.sendRequest(request1, true).unwrap()
                    // 6. Connection error propagates to pollReady.
                    conn.drive(client.ready()).expectErr("connection error")
                }
            Join(srv1, client1)
        }
    }
}
