// port-lint: tests tests/ping_pong.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2.h2tests.tests.pingpong

import io.github.kotlinmania.client.Connection
import io.github.kotlinmania.client.handshake
import io.github.kotlinmania.frame.Ping
import io.github.kotlinmania.futures.StreamExt
import io.github.kotlinmania.futures.channel.oneshot
import io.github.kotlinmania.futures.channel.oneshot.channel
import io.github.kotlinmania.futures.future.Join
import io.github.kotlinmania.futures.future.pollFn
import io.github.kotlinmania.h2.frames.Data
import io.github.kotlinmania.h2.h2support.src.assert.assertDefaultSettings
import io.github.kotlinmania.h2.h2support.src.assert.assertPing
import io.github.kotlinmania.h2.h2support.src.frames.Mock
import io.github.kotlinmania.h2.h2support.src.frames.eos
import io.github.kotlinmania.h2.h2support.src.frames.headers
import io.github.kotlinmania.h2.h2support.src.frames.intoParts
import io.github.kotlinmania.h2.h2support.src.frames.method
import io.github.kotlinmania.h2.h2support.src.frames.ping
import io.github.kotlinmania.h2.h2support.src.frames.pong
import io.github.kotlinmania.h2.h2support.src.frames.request
import io.github.kotlinmania.h2.h2support.src.frames.response
import io.github.kotlinmania.h2.h2support.src.frames.status
import io.github.kotlinmania.h2.h2support.src.futureext.join
import io.github.kotlinmania.h2.h2support.src.mock.idleMs
import io.github.kotlinmania.h2.h2support.src.traceInit
import io.github.kotlinmania.h2.h2support.src.util.concat
import io.github.kotlinmania.h2.h2support.src.util.yieldOnce
import io.github.kotlinmania.h2.h2tests.tests.goaway.goAway
import io.github.kotlinmania.h2support.prelude.*
import io.github.kotlinmania.http.response.builder
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.tokio.spawn

public class PingPongTests {
    @kotlin.test.Test
    public fun recvSinglePing() {
        traceInit()
        var (m, mock) = Mock.new()
        // Create the handshake
        val h2 =
            run {
                val (client, conn) = handshake(m)
                conn.unwrap()
            }
        val mock1 =
            run {
                mock.assertClientHandshake()
                val frame = Ping.new(Unit)
                mock.send(frame.into()).unwrap()
                val frame1 = mock.next()!!
                val pong = assertPing(frame1.unwrap())
                // Payload is correct
                check(pong.payload() == UByteArray.default())
                // Is ACK
                check(pong.isAck())
            }
        join(mock1, h2)
    }

    @kotlin.test.Test
    public fun recvMultiplePings() {
        traceInit()
        var (io, client) = Mock.new()
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                client.sendFrame(ping(List(8) { 1 }))
                client.sendFrame(ping(List(8) { 2 }))
                client.recvFrame(ping(List(8) { 1 }).pong())
                client.recvFrame(ping(List(8) { 2 }).pong())
            }
        val srv =
            run {
                val s = io.github.kotlinmania.h2.h2tests.tests.clientrequest.handshake(io)
                check(s.next() == null)
            }
        Join(client1, srv)
    }

    @kotlin.test.Test
    public fun pongHasHighestPriority() {
        traceInit()
        var (io, client) = Mock.new()
        val data = Bytes.from(Vec.fromElem(0u.toUByte(), 16384, PrimitiveLayouts.U8))
        val dataClone = data.clone()
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                client.sendFrame(headers(1).request("POST", "https://http2.akamai.com/"))
                client.sendFrame(Data(1, dataClone).eos())
                client.sendFrame(ping(List(8) { 1 }))
                client.recvFrame(ping(List(8) { 1 }).pong())
                client.recvFrame(headers(1).response(200).eos())
            }
        val srv =
            run {
                val s = io.github.kotlinmania.h2.h2tests.tests.clientrequest.handshake(io)
                var (req, stream) = s.next()!!.unwrap()
                check(req.method() == "POST")
                val body = req.intoParts().second
                val body1 = concat(body).expect("body")
                check(body1.len() == data.len())
                val res =
                    Response
                        .builder()
                        .status(200)
                        .body(Unit)
                        .unwrap()
                stream.sendResponse(res, true).expect("response")
                check(s.next() == null)
            }
        Join(client1, srv)
    }

    @kotlin.test.Test
    public fun userPingPong() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv.recvFrame(ping(Ping.USER))
                srv.sendFrame(ping(Ping.USER).pong())
                srv.recvFrame(goAway(0))
                srv.recvEof()
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                // yield once so we can ack server settings
                conn.drive(yieldOnce())
                // `pingPong()` method conflict with mock future ext trait.
                val pingPong = Connection.pingPong(conn).expect("taking ping_pong")
                pingPong.sendPing(Ping.opaque()).expect("send ping")
                // multiple pings results in a user error...
                check(pingPong.sendPing(Ping.opaque()).expectErr("ping 2").toString() == "user error: send_ping before received previous pong")
                conn.drive(pollFn({ cx -> pingPong.pollPong(cx) })).unwrap()
                drop(client)
                conn.expect("client")
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun userNotifiesWhenConnectionCloses() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val settings = srv.assertClientHandshake()
                assertDefaultSettings(settings)
                srv
            }
        val client1 =
            run {
                var (client, conn) = handshake(io)
                // yield once so we can ack server settings
                conn.drive(yieldOnce())
                conn
            }
        var (srv2, client2) = Join(srv1, client1)
        // `pingPong()` method conflict with mock future ext trait.
        val pingPong = Connection.pingPong(client2).expect("taking ping_pong")
        // Spawn a thread so we can park a task waiting on `pollPong`, and then
        // drop the client and be sure the parked task is notified...
        val (tx, rx) = channel()
        spawn(run {
            pollFn({ cx -> pingPong.pollPong(cx) }).expectErr("poll_pong should error")
            tx.send(pingPong).unwrap()
        })
        // Sleep to let the ping thread park its task...
        idleMs(50uL)
        drop(client2)
        drop(srv2)
        val pingPong1 = rx.expect("ping pong spawn join")
        // Now that the connection is closed, also test `sendPing` errors...
        check(pingPong1.sendPing(Ping.opaque()).expectErr("send_ping").toString() == "broken pipe")
    }
}
