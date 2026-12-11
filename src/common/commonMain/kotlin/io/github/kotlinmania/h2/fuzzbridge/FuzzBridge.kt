// port-lint: source fuzz_bridge.rs
package io.github.kotlinmania.h2.fuzzbridge

import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.hpack.decoder.Decoder
import io.github.kotlinmania.h2.hpack.encoder.Encoder
import io.github.kotlinmania.h2.hpack.header.Header
import io.github.kotlinmania.http.header.name.HeaderName
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.io.cursor.Cursor
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.ops.controlflow.ControlFlow
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.str.fromUtf8

public fun fuzzHpack(data: List<UByte>) {
    val decoder = Decoder.new(0)
    val buf = BytesMut.new()
    buf.extend(data)
    decoder.decode(Cursor.new(buf), { h -> ControlFlow.Continue<Unit, Unit>(Unit) })
    when (val matchVal = fromUtf8(data)) {
        is Result.Ok -> {
            val s = matchVal.okValue()
            when (val matchVal1 = Method.fromBytes(s.encodeToByteArray().map { it.toUByte() })) {
                is Result.Ok -> {
                    val h = matchVal1.okValue()
                    val m = Header.Method(h)
                    val encoder = Encoder.new(0, 0)
                    encode(encoder, Vec.from(listOf(m), NativeHandleTypeLayout<Header>()))
                }
                else -> {}
            }
        }
        else -> {}
    }
}

internal fun encode(e: Encoder, hdrs: Vec<Header<HeaderName?>, Global>): BytesMut {
    val dst = BytesMut.withCapacity(1024)
    e.encode(ArrayDeque(hdrs.asSlice()), dst)
    return dst
}
