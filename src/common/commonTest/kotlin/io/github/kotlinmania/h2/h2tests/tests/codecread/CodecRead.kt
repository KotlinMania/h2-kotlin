// port-lint: tests tests/codec_read.rs
package io.github.kotlinmania.h2.h2tests.tests.codecread

import io.github.kotlinmania.client.handshake
import io.github.kotlinmania.futures.StreamExt
import io.github.kotlinmania.h2.h2support.src.Codec
import io.github.kotlinmania.h2.h2support.src.assert.assertClosed
import io.github.kotlinmania.h2.h2support.src.assert.assertDefaultSettings
import io.github.kotlinmania.h2.h2support.src.assert.pollErr
import io.github.kotlinmania.h2.h2support.src.assert.pollFrame
import io.github.kotlinmania.h2.h2support.src.frames.Mock
import io.github.kotlinmania.h2.h2support.src.frames.eos
import io.github.kotlinmania.h2.h2support.src.frames.field
import io.github.kotlinmania.h2.h2support.src.frames.headers
import io.github.kotlinmania.h2.h2support.src.frames.intoParts
import io.github.kotlinmania.h2.h2support.src.frames.reason
import io.github.kotlinmania.h2.h2support.src.frames.request
import io.github.kotlinmania.h2.h2support.src.frames.response
import io.github.kotlinmania.h2.h2support.src.frames.status
import io.github.kotlinmania.h2.h2support.src.futureext.join
import io.github.kotlinmania.h2.h2support.src.prelude.buildLargeHeaders
import io.github.kotlinmania.h2.h2support.src.raw.rawCodec
import io.github.kotlinmania.h2.h2support.src.traceInit
import io.github.kotlinmania.h2support.prelude.*
import io.github.kotlinmania.http.request.builder
import io.github.kotlinmania.mockio.Builder
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.tokio.io.AsyncReadExt

public class CodecReadTests {
    @kotlin.test.Test
    public fun readNone() {
        val codec = Codec.from(Builder.new().build())
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readFrameTooBig() {}

    // ===== DATA =====
    @kotlin.test.Test
    public fun readDataNoPadding() {
        val codec = rawCodec(read, 0, 0, 5, 0, 0, 0, 0, 0, 1, "hello")
        val data = pollFrame(Data, codec)
        check(data.streamId() == 1)
        check(data.payload() == "hello".encodeToByteArray())
        check(!data.isEndStream())
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readDataEmptyPayload() {
        val codec = rawCodec(read, 0, 0, 0, 0, 0, 0, 0, 0, 1)
        val data = pollFrame(Data, codec)
        check(data.streamId() == 1)
        check(data.payload() == "".encodeToByteArray())
        check(!data.isEndStream())
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readDataEndStream() {
        val codec = rawCodec(read, 0, 0, 5, 0, 1, 0, 0, 0, 1, "hello")
        val data = pollFrame(Data, codec)
        check(data.streamId() == 1)
        check(data.payload() == "hello".encodeToByteArray())
        check(data.isEndStream())
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readDataPadding() {
        val codec = rawCodec(read, 0, 0, 16, 0, 0x8, 0, 0, 0, 1, 5, "helloworld", "\u0000\u0000\u0000\u0000\u0000")
        val data = pollFrame(Data, codec)
        check(data.streamId() == 1)
        check(data.payload() == "helloworld".encodeToByteArray())
        check(!data.isEndStream())
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readPushPromise() {
        val codec = rawCodec(read, 0, 0, 0x5, 0x5, 0x4, 0, 0, 0, 0x1, 0, 0, 0, 0x2, 0x82)
        val pp = pollFrame(PushPromise, codec)
        check(pp.streamId() == 1)
        check(pp.promisedId() == 2)
        check(pp.intoParts().first.method == Method.GET)
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readDataStreamIdZero() {
        val codec = rawCodec(read, 0, 0, 5, 0, 0, 0, 0, 0, 0, "hello")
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
        traceInit()
        var (io, srv) = Mock.new()
        val large = buildLargeHeaders()
        val frame = large.fold(headers(1).response(200), { frame, (name, value) -> frame.field(name, value) }).eos()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(headers(1).request("GET", "https://http2.akamai.com/").eos())
                srv.sendFrame(frame)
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
                        val res = client.sendRequest(request, true).expect("send_request").first.expect("response")
                        check(res.status() == StatusCode.OK)
                        val (head, body) = res.intoParts()
                        val expected =
                            large.fold(HeaderMap.new(), { map, (name, value) ->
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
        traceInit()
        // Note: add test for updating max frame length in flight as well?
        val codec = rawCodec(read, 0, 0, 5, 0, 0, 0, 0, 0, 1, "hello", 0, 64, 1, 0, 0, 0, 0, 0, 1, vec, 0, 16385)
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
        val codec = rawCodec(read, 0, 0, 22, 7, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 11, "too_many_pings")
        val data = pollFrame(GoAway, codec)
        check(data.reason() == Reason.ENHANCE_YOUR_CALM)
        check(data.lastStreamId() == 1)
        check(data.debugData() == "too_many_pings".encodeToByteArray())
        assertClosed(codec)
    }

    @kotlin.test.Test
    public fun readGoawayStreamIdNotZero() {
        val codec = rawCodec(read, 0, 0, 8, 7, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0)
        pollErr(codec)
    }
}
