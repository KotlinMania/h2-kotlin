package io.github.kotlinmania.h2fuzz.main

import io.github.kotlinmania.envlogger.init
import io.github.kotlinmania.futures.Future
import io.github.kotlinmania.futures.core.stream.Stream
import io.github.kotlinmania.futures.stream.FuturesUnordered
import io.github.kotlinmania.h2fuzz.Client
import io.github.kotlinmania.honggfuzz.fuzz
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.request.builder
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokio.io.ReadBuf
import io.github.kotlinmania.tokio.runtime.Runtime

public open class MockIo(
    public var input: List<UByte>,
) : AsyncRead,
    AsyncWrite {
    public open fun nextByte(): UByte? =
        when (val matchVal = this.input.firstOrNull()) {
            null -> {
                null
            }
            else -> {
                val c = matchVal
                this.input = ((this.input).subList(1, (this.input).size))
                c
            }
        }

    public open fun nextU32(): UInt = ((this.nextByte() ?: 0u.toUByte()).toUInt()) shl 8 or (this.nextByte() ?: 0u.toUByte()).toUInt()

    public open fun pollRead(cx: Context, buf: ReadBuf): Poll<Result<Unit, Error>> {
        var len = this.nextU32().toInt()
        return if (this.input.isEmpty()) {
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        } else if (len == 0) {
            cx.waker().clone().wake()
            Poll.Pending
        } else {
            if (len > this.input.size) {
                len = this.input.size
            }
            if (len > buf.remaining()) {
                len = buf.remaining()
            }
            buf.putSlice(((this.input).subList(len, (this.input).size)))
            this.input = ((this.input).subList(len, (this.input).size))
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
    }

    public open fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> {
        val len = minOf(this.nextU32().toInt(), buf.size)
        return if (len == 0) {
            if (this.input.isEmpty()) {
                Poll.Ready(Result.Err(ErrorKind.BrokenPipe.into()))
            } else {
                cx.waker().clone().wake()
                Poll.Pending
            }
        } else {
            Poll.Ready(Result.Ok(len))
        }
    }

    public open fun pollFlush(cx: Context): Poll<Result<Unit, Error>> = Poll.Ready(Result.Ok<Unit, Any?>(Unit))

    public open fun pollShutdown(cx: Context): Poll<Result<Unit, Error>> = Poll.Ready(Result.Ok<Unit, Any?>(Unit))

    public companion object
}

internal fun run(script: List<UByte>): Result<Unit, io.github.kotlinmania.rustlang.core.error.Error> {
    val io = MockIo(input = script)
    var (h2, connection) = when (val tryResult = Client.handshake(io)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, io.github.kotlinmania.rustlang.core.error.Error>(tryResult.errValue()) }
    val futs = FuturesUnordered.new()
    val future =
        Future.pollFn(closure@{ cx ->
            when (val matchVal = when (val tryResult = Pin.new(connection).poll(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue()) }) {
                is Poll.Ready -> {
                    return@closure Poll.Ready(Result.Ok<Any?, io.github.kotlinmania.rustlang.core.error.Error>(Unit))
                }
                else -> {}
            }
            while (futs.len() < 128) {
                if (!when (val tryResult = h2.pollReady(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue()) }.isReady()) {
                    break
                }
                val request =
                    Request
                        .builder()
                        .method(Method.POST)
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                var (resp, send) = when (val tryResult = h2.sendRequest(request, false)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue()) }
                send.sendData(Vec.fromElem(0u.toUByte(), 32769, PrimitiveLayouts.U8).into(), true).unwrap()
                drop(send)
                futs.push(resp)
            }
            while (true) {
                run {
                    val matchVal1 = Pin.new(futs).pollNext(cx)
                    when {
                        matchVal1 == Poll.Pending -> {
                            break
                        }
                        matchVal1 is Poll.Ready && matchVal1.value == null -> {
                            break
                        }
                        matchVal1 is Poll.Ready && matchVal1.value != null && matchVal1.value is Result.Ok -> {
                            val r = matchVal1
                            println("$r")
                        }
                        matchVal1 is Poll.Ready && matchVal1.value != null && matchVal1.value is Result.Err -> {
                            val r1 = matchVal1
                            println("$r1")
                        }
                        else -> error("unreachable")
                    }
                }
            }
            Poll.Pending
        })
    when (val tryResult = future) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err<Unit, io.github.kotlinmania.rustlang.core.error.Error>(tryResult.errValue())
    }
    return Result.Ok<Unit, io.github.kotlinmania.rustlang.core.error.Error>(Unit)
}

internal fun main() {
    init()
    val rt = Runtime.new().unwrap()
    while (true) {
        fuzz({ data: List<UByte> ->
            println("${rt.blockOn(run(data))}")
        })
    }
}
