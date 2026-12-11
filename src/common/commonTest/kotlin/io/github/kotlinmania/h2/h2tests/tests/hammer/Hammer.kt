// port-lint: tests tests/hammer.rs
package io.github.kotlinmania.h2.h2tests.tests.hammer

import io.github.kotlinmania.client.handshake
import io.github.kotlinmania.futures.FutureExt
import io.github.kotlinmania.futures.StreamExt
import io.github.kotlinmania.futures.TryFutureExt
import io.github.kotlinmania.h2.h2support.src.frames.data
import io.github.kotlinmania.h2.h2support.src.frames.status
import io.github.kotlinmania.h2support.prelude.*
import io.github.kotlinmania.http.response.builder
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.net.socketaddr.SocketAddr
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchAdd
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.thread.JoinHandle
import io.github.kotlinmania.thread.spawn
import io.github.kotlinmania.tokio.net.TcpListener
import io.github.kotlinmania.tokio.net.TcpStream
import io.github.kotlinmania.tokio.runtime.Runtime

public open class Server internal constructor(
    internal var addr: SocketAddr,
    public var reqs: AtomicUsize,
    joinCtorArg: JoinHandle<Unit>?,
) {
    public var join: JoinHandle<Unit>? = joinCtorArg
        internal set

    public open fun addr(): SocketAddr = this.addr

    public open fun requestCount(): Int = this.reqs.load(Ordering.Acquire)

    public companion object {
        public operator fun invoke(
            addr: SocketAddr,
            reqs: AtomicUsize,
            join: JoinHandle<Unit>?,
        ): Server = Server(
            addr = addr,
            reqs = reqs,
            joinCtorArg = join,
        )

        public fun serve(mkData: () -> Bytes): Server {
            val mkData1 = mkData
            val rt = Runtime.new().unwrap()
            val listener = rt.blockOn(TcpListener.bind(SocketAddr.from(Pair(listOf(127, 0, 0, 1), 0)))).unwrap()
            val addr = listener.localAddr().unwrap()
            val reqs = AtomicUsize.new(0)
            val reqs2 = reqs.clone()
            val join =
                spawn({
                    val server =
                        while (true) {
                            val socket = listener.accept().map({ (s, _) -> s })
                            val reqs1 = reqs2.clone()
                            val mkData2 = mkData1.clone()
                            io.github.kotlinmania.tokio.spawn(when (val matchVal = handleRequest(socket, reqs1, mkData2)) {
                                is Result.Err -> {
                                    val e = matchVal.errValue()
                                    println("serve conn error: $e")
                                }
                                else -> {}
                            })
                        }
                    rt.blockOn(server)
                })
            return Server(addr = addr, join = join, reqs = reqs)
        }
    }
}

internal fun handleRequest(socket: Result<TcpStream, Error>, reqs: AtomicUsize, mkData: () -> Bytes): Result<Unit, io.github.kotlinmania.rustlang.core.error.Error> {
    val conn = Server.handshake(when (val tryResult = socket) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, io.github.kotlinmania.rustlang.core.error.Error>(tryResult.errValue()) })
    while (true) {
        val matchVal = conn.next()
        if (matchVal == null) break
        val result = matchVal
        var (_, respond) = when (val tryResult = result) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, io.github.kotlinmania.rustlang.core.error.Error>(tryResult.errValue()) }
        reqs.fetchAdd(1, Ordering.Release)
        val response =
            Response
                .builder()
                .status(StatusCode.OK)
                .body(Unit)
                .unwrap()
        val send = when (val tryResult = respond.sendResponse(response, false)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, io.github.kotlinmania.rustlang.core.error.Error>(tryResult.errValue()) }
        when (val tryResult = send.sendData(mkData(), true)) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err<Unit, io.github.kotlinmania.rustlang.core.error.Error>(tryResult.errValue())
        }
    }
    return Result.Ok<Unit, io.github.kotlinmania.rustlang.core.error.Error>(Unit)
}

public class HammerTests {
    @kotlin.test.Test
    public fun hammerClientConcurrency() {
        // This reproduces issue #326.
        val N: Int = 5000
        val server = Server.serve({ Bytes.fromStatic("hello world!".encodeToByteArray().map { it.toUByte() }) })
        val addr = server.addr()
        val rsps = AtomicUsize.new(0)
        for (i in 0 until N) {
            print("sending $i")
            val rsps1 = rsps.clone()
            val tcp = TcpStream.connect(addr)
            val tcp1 =
                tcp.then({ res ->
                    val tcp1 = res.unwrap()
                    handshake(tcp1)
                }).then({ res ->
                    val rsps2 = rsps1
                    var (client, h2) = res.unwrap()
                    val request =
                        Request
                            .builder()
                            .uri("https://http2.akamai.com/")
                            .body(Unit)
                            .unwrap()
                    var (response, stream) = client.sendRequest(request, false).unwrap()
                    stream.sendTrailers(HeaderMap.new()).unwrap()
                    io.github.kotlinmania.tokio.spawn(run {
                        h2.unwrap()
                    })
                    response.andThen(
                        closure@{ response1 ->
                            var body = response1.intoBody()
                            run {
                                while (true) {
                                    val matchVal = body.data()
                                    if (matchVal == null) break
                                    val res1 = matchVal
                                    when (val tryResult = res1) {
                                        is Result.Ok<*, *> -> tryResult.okValue()
                                        is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue())
                                    }
                                }
                                when (val tryResult = body.trailers()) {
                                    is Result.Ok<*, *> -> tryResult.okValue()
                                    is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue())
                                }
                                Result.Ok<Unit, Any?>(Unit)
                            }
                        },
                    ).mapErr({ e ->
                        error("client error: $e")
                    }).map({
                        rsps2.fetchAdd(1, Ordering.Release)
                    })
                })
            val rt = Runtime.new().unwrap()
            rt.blockOn(tcp1)
            println("...done")
        }
        println("all done")
        check(N == rsps.load(Ordering.Acquire))
        check(N == server.requestCount())
    }
}
