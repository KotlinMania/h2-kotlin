// port-lint: tests tests/ping_pong.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2.h2tests.tests.pingpong

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futures.channel.oneshot.channel
import io.github.kotlinmania.futures.util.future.pollfn.pollFn
import io.github.kotlinmania.futures.util.stream.stream.StreamExt
import io.github.kotlinmania.h2.client.Connection
import io.github.kotlinmania.h2.client.handshake
import io.github.kotlinmania.h2.client.pingPong
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.h2support.src.assert.assertPing
import io.github.kotlinmania.h2.h2support.src.frames.Mock
import io.github.kotlinmania.h2.h2support.src.frames.data
import io.github.kotlinmania.h2.h2support.src.frames.goAway
import io.github.kotlinmania.h2.h2support.src.frames.headers
import io.github.kotlinmania.h2.h2support.src.frames.ping
import io.github.kotlinmania.h2.h2support.src.futureext.join
import io.github.kotlinmania.h2.h2support.src.mock.idleMs
import io.github.kotlinmania.h2.h2support.src.prelude.*
import io.github.kotlinmania.h2.h2support.src.trace.init
import io.github.kotlinmania.h2.h2support.src.util.concat
import io.github.kotlinmania.h2.h2support.src.util.yieldOnce
import io.github.kotlinmania.h2.share.Ping
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.http.response.builder
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.std.thread.current
import io.github.kotlinmania.tokio.spawn

public class PingPongTests {
    @kotlin.test.Test
    public fun recvSinglePing() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (m, mock) = Mock.new()
        // Create the handshake
        val h2 = run {
            val (client, conn) = handshake(m).unwrap()
            conn.unwrap()
        }
        val mock1 = run {
            mock.assertClientHandshake()
            val frame = Frame.Ping.new(Unit)
            mock.send(frame.into()).unwrap()
            val frame1 = mock.next()!!
            val pong = when (val matchVal = frame1.unwrap()) {
                is Frame.Ping -> {
                    val (v) = matchVal
                    v
                }
                else -> {
                    val f = matchVal
                    error("expected PING; actual=$f")
                }
            }
            // Payload is correct
            check(pong.payload() == UByteArray.default())
            // Is ACK
            check(pong.isAck())
        }
        join(mock1, h2)
    }

    @kotlin.test.Test
    public fun recvMultiplePings() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(ping(List(8) { 1 }))
            client.sendFrame(ping(List(8) { 2 }))
            client.recvFrame(ping(List(8) { 1 }).pong())
            client.recvFrame(ping(List(8) { 2 }).pong())
        }
        val srv = run {
            var s = io.github.kotlinmania.h2.server.handshake(io).expect("handshake")
            check(s.next() == null)
        }
        join(client1, srv)
    }

    @kotlin.test.Test
    public fun pongHasHighestPriority() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, client) = Mock.new()
        val data = Bytes.from(Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8))
        val dataClone = data.clone()
        val client1 = run {
            val settings = client.assertServerHandshake()
            assertDefaultSettings(settings)
            client.sendFrame(headers(1).request("POST", "https://http2.akamai.com/"))
            client.sendFrame(data(1, dataClone).eos())
            client.sendFrame(ping(List(8) { 1 }))
            client.recvFrame(ping(List(8) { 1 }).pong())
            client.recvFrame(headers(1).response(200).eos())
        }
        val srv = run {
            var s = io.github.kotlinmania.h2.server.handshake(io).expect("handshake")
            var (req, stream) = s.next()!!.unwrap()
            check(req.method() == "POST")
            val body = req.intoParts().second
            val body1 = concat(body).expect("body")
            check(body1.len() == data.len())
            val res = Response.builder().status(200).body(Unit).unwrap()
            stream.sendResponse(res, true).expect("response")
            check(s.next() == null)
        }
        join(client1, srv)
    }

    @kotlin.test.Test
    public fun userPingPong() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, srv) = Mock.new()
        val srv1 = run {
            val settings = srv.assertClientHandshake()
            assertDefaultSettings(settings)
            srv.recvFrame(ping(Frame.Ping.USER))
            srv.sendFrame(ping(Frame.Ping.USER).pong())
            srv.recvFrame(goAway(0))
            srv.recvEof()
        }
        val client1 = run {
            var (client, conn) = handshake(io).expect("client handshake")
            // yield once so we can ack server settings
            conn.drive(yieldOnce())
            // `pingPong()` method conflict with mock future ext trait.
            var pingPong = Connection.pingPong(conn).expect("taking ping_pong")
            pingPong.sendPing(Ping.opaque()).expect("send ping")
            // multiple pings results in a user error...
            check(pingPong.sendPing(Ping.opaque()).expectErr("ping 2").toString() == "user error: send_ping before received previous pong")
            conn.drive(pollFn({ cx -> pingPong.pollPong(cx) })).unwrap()
            drop(client)
            conn.expect("client")
        }
        join(srv1, client1)
    }

    @kotlin.test.Test
    public fun userNotifiesWhenConnectionCloses() {
        val guard = init()
        val span = infoSpan("test", "{}", current().name().expect("test threads must be named"))
        val e = span.enter()
        var (io, srv) = Mock.new()
        val srv1 = run {
            val settings = srv.assertClientHandshake()
            assertDefaultSettings(settings)
            srv
        }
        val client1 = run {
            var (client, conn) = handshake(io).expect("client handshake")
            // yield once so we can ack server settings
            conn.drive(yieldOnce())
            conn
        }
        var (srv2, client2) = join(srv1, client1)
        // `pingPong()` method conflict with mock future ext trait.
        var pingPong = Connection.pingPong(client2).expect("taking ping_pong")
        // Spawn a thread so we can park a task waiting on `pollPong`, and then
        // drop the client and be sure the parked task is notified...
        val (tx, rx) = channel()
        spawn(run {
            pollFn({ cx -> pingPong.pollPong(cx) }).expectErr("poll_pong should error")
            tx.send(pingPong).unwrap()
        })
        // Sleep to let the ping thread park its task...
        idleMs(50)
        drop(client2)
        drop(srv2)
        var pingPong1 = rx.expect("ping pong spawn join")
        // Now that the connection is closed, also test `sendPing` errors...
        check(pingPong1.sendPing(Ping.opaque()).expectErr("send_ping").toString() == "broken pipe")
    }
}
