// port-lint: tests future_ext.rs
package io.github.kotlinmania.h2support.futureext

import io.github.kotlinmania.futures.core.future.TryFuture
import io.github.kotlinmania.futures.future.Join3
import io.github.kotlinmania.futures.future.Join4
import io.github.kotlinmania.futures.future.JoinAll
import io.github.kotlinmania.futures.future.TryJoin
import io.github.kotlinmania.futures.macro.join.Join
import io.github.kotlinmania.futures.macro.select.Select
import io.github.kotlinmania.futures.util.future.future.FutureExt
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.getMut
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.store
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.task.wake.Waker
import io.github.kotlinmania.rustlang.std.task.Wake

/**
 * Future extension helpers that are useful for tests
 */
public interface TestFuture<SelfType : TestFuture<SelfType>> : Future<Any?> {
    /**
     * Drive `other` by polling `self`.
     *
     * `self` must not resolve before `other` does.
     */
    public fun <OutputT, OutputSelf, T> drive(other: T): Drive<SelfType, T> where T : Future<OutputT> = Drive(driver = this, future = other.wakened())

    public fun wakened(): Wakened<SelfType> = Wakened(future = Box.pin(this), woken = AtomicBool.new(true))
}

/**
 * Wraps futures.future.join to ensure that the futures are only polled if they are woken.
 */
public fun <OutputFut1, OutputFut2, Fut1, Fut2> join(future1: Fut1, future2: Fut2): Join<Wakened<Fut1>, Wakened<Fut2>> where Fut1 : Future<OutputFut1>, Fut2 : Future<OutputFut2> = io.github.kotlinmania.futures.macro.join.join(future1.wakened(), future2.wakened())

/**
 * Wraps futures.future.join3 to ensure that the futures are only polled if they are woken.
 */
public fun <OutputFut1, OutputFut2, OutputFut3, Fut1, Fut2, Fut3> join3(future1: Fut1, future2: Fut2, future3: Fut3): Join3<Wakened<Fut1>, Wakened<Fut2>, Wakened<Fut3>> where Fut1 : Future<OutputFut1>, Fut2 : Future<OutputFut2>, Fut3 : Future<OutputFut3> = io.github.kotlinmania.futures.util.future.join.join3(future1.wakened(), future2.wakened(), future3.wakened())

/**
 * Wraps futures.future.join4 to ensure that the futures are only polled if they are woken.
 */
public fun <OutputFut1, OutputFut2, OutputFut3, OutputFut4, Fut1, Fut2, Fut3, Fut4> join4(future1: Fut1, future2: Fut2, future3: Fut3, future4: Fut4): Join4<Wakened<Fut1>, Wakened<Fut2>, Wakened<Fut3>, Wakened<Fut4>> where Fut1 : Future<OutputFut1>, Fut2 : Future<OutputFut2>, Fut3 : Future<OutputFut3>, Fut4 : Future<OutputFut4> = io.github.kotlinmania.futures.util.future.join.join4(future1.wakened(), future2.wakened(), future3.wakened(), future4.wakened())

/**
 * Wraps futures.future.tryJoin to ensure that the futures are only polled if they are woken.
 */
public fun <OutputFut1, OutputFut2, Fut1, Fut2> tryJoin(future1: Fut1, future2: Fut2): TryJoin<Wakened<Fut1>, Wakened<Fut2>> where Fut1 : TryFuture, Fut1 : Future<OutputFut1>, Fut2 : Future<OutputFut2> = io.github.kotlinmania.futures.macro.join.tryJoin(future1.wakened(), future2.wakened())

/**
 * Wraps futures.future.select to ensure that the futures are only polled if they are woken.
 */
public fun <OutputA, OutputB, A, B> select(future1: A, future2: B): Select<Wakened<A>, Wakened<B>> where A : Future<OutputA>, B : Future<OutputB> = io.github.kotlinmania.futures.macro.select.select(future1.wakened(), future2.wakened())

/**
 * Wraps futures.future.joinAll to ensure that the futures are only polled if they are woken.
 */
public fun <Output, I> joinAll(iter: I): JoinAll<Wakened<Item>> = io.github.kotlinmania.futures.future.joinAll(iter.map({ f -> f.wakened() }))

/**
 * A future that only polls the inner future if it has been woken (after the initial poll).
 */
public open class Wakened<T>(
    public var future: Pin<T>,
    public var woken: AtomicBool,
) {
    public companion object
}

/**
 * A future that only polls the inner future if it has been woken (after the initial poll).
 */
public fun <Output, T> Wakened<T>.poll(cx: Context): Poll<Output> where T : Future<Output> {
    val thisRef = this.getMut()
    if (!thisRef.woken.load(Ordering.SeqCst)) {
        return Poll.Pending
    }
    thisRef.woken.store(false, Ordering.SeqCst)
    val myWaker = IfWokenWaker(inner = cx.waker().clone(), wakened = thisRef.woken.clone())
    val myWaker1 = myWaker.into()
    val cx1 = Context.fromWaker(myWaker1)
    return thisRef.future.asMut().poll(cx1)
}

public open class IfWokenWaker(
    public var inner: Waker,
    public var wakened: AtomicBool,
) : Wake {
    public open fun wake() {
        this.wakened.store(true, Ordering.SeqCst)
        this.inner.wakeByRef()
    }

    public companion object
}

/**
 * Drive `other` by polling `self`.
 *
 * `self` must not resolve before `other` does.
 */
public fun <OutputT, OutputSelf, T> T.drive(other: T): Drive<T, T> where T : Future<OutputT> = Drive(driver = this, future = other.wakened())

public fun <Output, T : Future<Output>> T.wakened(): Wakened<T> = Wakened(future = Box.pin(this), woken = AtomicBool.new(true))

// ===== Drive ======

/**
 * Drive a future to completion while also polling the driver
 *
 * This is useful for H2 futures that also require the connection to be polled.
 */
public open class Drive<T, U>(
    public var driver: T,
    public var future: Wakened<U>,
) {
    public companion object
}

public fun <OutputT, OutputU, T, U> Drive<T, U>.poll(cx: Context): Poll<OutputU> where T : Future<OutputT>, U : Future<OutputU> {
    var looped = false
    while (true) {
        when (val matchVal = this.future.pollUnpin(cx)) {
            is Poll.Ready -> {
                val (value) = matchVal
                return Poll.Ready(value)
            }
            Poll.Pending -> {}
        }
        when (this.driver.pollUnpin(cx)) {
            is Poll.Ready -> {
                if (looped) {
                    // Try polling the future one last time
                    error("driver resolved before future")
                } else {
                    looped = true
                    continue
                }
            }
            Poll.Pending -> {}
        }
        return Poll.Pending
    }
}
