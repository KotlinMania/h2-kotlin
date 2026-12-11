// port-lint: tests util.rs
package io.github.kotlinmania.h2support.util

import io.github.kotlinmania.bytes.buf.bufmut.BufMut
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futures.core.task.ready
import io.github.kotlinmania.futures.util.future.pollfn.pollFn
import io.github.kotlinmania.h2support.Frame
import io.github.kotlinmania.h2support.RecvStream
import io.github.kotlinmania.h2support.SendStream
import io.github.kotlinmania.h2support.frames.data
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.copyFromSlice
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

public fun byteStr(s: String): Frame.BytesStr = Frame.BytesStr.tryFrom(Bytes.copyFromSlice(s.encodeToByteArray().map { it.toUByte() })).unwrap()

public fun concat(body: RecvStream): Result<Bytes, Error> {
    val vec = Vec.new()
    while (true) {
        val matchVal = body.data()
        if (matchVal == null) break
        val chunk = matchVal
        vec.put(when (val tryResult = chunk) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Bytes, Error>(tryResult.errValue()) })
    }
    return Result.Ok<Bytes, Error>(vec.into())
}

public fun yieldOnce() {
    var yielded = false
    pollFn({ cx ->
        if (yielded) {
            Poll.Ready(Unit)
        } else {
            yielded = true
            cx.waker().clone().wake()
            Poll.Pending
        }
    })
}

/**
 * Should only be called after a non-0 capacity was requested for the stream.
 */
public fun waitForCapacity(stream: SendStream<Bytes>, target: Int): WaitForCapacity = WaitForCapacity(stream = stream, target = target)

public open class WaitForCapacity(
    internal var stream: SendStream<Bytes>?,
    public var target: Int,
) : Future<SendStream<Bytes>> {
    public open fun stream(): SendStream<Bytes> = this.stream!!

    public open fun poll(cx: Context): Poll<SendStream<Bytes>> {
        while (true) {
            ready(this.stream().pollCapacity(cx)).unwrap()
            val act = this.stream().capacity()
            // If a non-0 capacity was requested for the stream before calling
            // waitForCapacity, then pollCapacity should return Pending
            // until there is a non-0 capacity.
            check(act != 0)
            if (act >= this.target) {
                return Poll.Ready((this.stream.also { this.stream = null })!!)
            }
        }
    }

    public companion object
}
