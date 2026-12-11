// port-lint: tests tests/codec_read.rs
package io.github.kotlinmania.h2.h2tests.tests.codecread

import io.github.kotlinmania.futures.util.stream.stream.StreamExt
import io.github.kotlinmania.h2.client.handshake
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.h2support.src.Codec
import io.github.kotlinmania.h2.h2support.src.frames.Mock
import io.github.kotlinmania.h2.h2support.src.frames.headers
import io.github.kotlinmania.h2.h2support.src.futureext.join
import io.github.kotlinmania.h2.h2support.src.prelude.*
import io.github.kotlinmania.h2.h2support.src.prelude.buildLargeHeaders
import io.github.kotlinmania.h2.h2support.src.trace.init
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.request.builder
import io.github.kotlinmania.http.status.StatusCode
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.std.thread.current
import io.github.kotlinmania.tokio.io.AsyncReadExt
import io.github.kotlinmania.tokiotest.io as mockio
import io.github.kotlinmania.tokiotest.io.Builder

public class CodecReadTests {
    @kotlin.test.Test
    public fun readNone() {
        var codec = Codec.from(Builder.new().build())
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readFrameTooBig() {}

    // ===== DATA =====
    @kotlin.test.Test
    public fun readDataNoPadding() {
        var codec = rawCodec(read, 0, 0, 5, 0, 0, 0, 0, 0, 1, "hello")
        val data = pollFrame(Data, codec)
        check(data.streamId() == 1)
        check(data.payload() == "hello".encodeToByteArray())
        check(!data.isEndStream())
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readDataEmptyPayload() {
        var codec = rawCodec(read, 0, 0, 0, 0, 0, 0, 0, 0, 1)
        val data = pollFrame(Data, codec)
        check(data.streamId() == 1)
        check(data.payload() == "".encodeToByteArray())
        check(!data.isEndStream())
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readDataEndStream() {
        var codec = rawCodec(read, 0, 0, 5, 0, 1, 0, 0, 0, 1, "hello")
        val data = pollFrame(Data, codec)
        check(data.streamId() == 1)
        check(data.payload() == "hello".encodeToByteArray())
        check(data.isEndStream())
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readDataPadding() {
        var codec = rawCodec(read, 0, 0, 16, 0, 0x8, 0, 0, 0, 1, 5, "helloworld", "\u0000\u0000\u0000\u0000\u0000")
        val data = pollFrame(Data, codec)
        check(data.streamId() == 1)
        check(data.payload() == "helloworld".encodeToByteArray())
        check(!data.isEndStream())
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readPushPromise() {
        var codec = rawCodec(read, 0, 0, 0x5, 0x5, 0x4, 0, 0, 0, 0x1, 0, 0, 0, 0x2, 0x82)
        val pp = pollFrame(PushPromise, codec)
        check(pp.streamId() == 1)
        check(pp.promisedId() == 2)
        check(pp.intoParts().first.method == Method.GET)
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readDataStreamIdZero() {
        var codec = rawCodec(read, 0, 0, 5, 0, 0, 0, 0, 0, 0, "hello")
        pollErr(codec)
    }

    // ===== HEADERS =====
    @kotlin.test.Test
    public fun readHeadersWithoutPseudo() {}

    @kotlin.test.Test
    public fun readHeadersWithPseudo() {}

    @kotlin.test.Test
    public fun readHeadersEmptyPayload() {}

    @kotlin.test.Test
    public fun readContinuationFrames() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, srv) = Mock.new()
        val large = buildLargeHeaders()
        val frame = large.iter().fold(headers(1).response(200), { frame, (name, value) -> frame.field(name, value) }).eos()
        val srv1 = run {
            val settings = srv.assertClientHandshake()
            assertDefaultSettings(settings)
            srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
            srv.sendFrame(frame)
        }
        val client1 = run {
            var (client, conn) = handshake(io).expect("handshake")
            val request = Request.builder().uri("https://http2.akamai.com/").body(Unit).unwrap()
            val req = run {
                val res = client.sendRequest(request, true).expect("send_request").first.expect("response")
                check(res.status() == StatusCode.OK)
                val (head, body) = res.intoParts()
                val expected = large.iter().fold(HeaderMap.new(), { map, (name, value) ->
                    map.append(name, value.parse().unwrap())
                    map
                })
                check(head.headers == expected)
            }
            conn.drive(req)
            conn.expect("client")
        }
        join(srv1, client1)
    }

    @kotlin.test.Test
    public fun updateMaxFrameLenAtRest() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        // Note: add test for updating max frame length in flight as well?
        var codec = rawCodec(read, 0, 0, 5, 0, 0, 0, 0, 0, 1, "hello", 0, 64, 1, 0, 0, 0, 0, 0, 1, vec, 0, 16385)
        check(pollFrame(Data, codec).payload() == "hello".encodeToByteArray())
        codec.setMaxRecvFrameSize(16384)
        check(codec.maxRecvFrameSize() == 16384)
        check(codec.next()!!.unwrapErr().toString() == "frame with invalid size")
        // drain codec buffer
        val buf = Vec.new()
        codec.getMut().readToEnd(buf).unwrap()
    }

    @kotlin.test.Test
    public fun readGoawayWithDebugData() {
        var codec = rawCodec(read, 0, 0, 22, 7, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 11, "too_many_pings")
        val data = pollFrame(GoAway, codec)
        check(data.reason() == Reason.ENHANCE_YOUR_CALM)
        check(data.lastStreamId() == 1)
        check(data.debugData() == "too_many_pings".encodeToByteArray())
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readGoawayStreamIdNotZero() {
        var codec = rawCodec(read, 0, 0, 8, 7, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0)
        pollErr(codec)
    }
}
