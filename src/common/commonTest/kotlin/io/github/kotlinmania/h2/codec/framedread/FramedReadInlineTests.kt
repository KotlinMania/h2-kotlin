// port-lint: tests codec/framed_read.rs
package io.github.kotlinmania.h2.codec.framedread

import io.github.kotlinmania.bytes.buf.bufmut.BufMut
import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.settings.DEFAULT_MAX_FRAME_SIZE
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

internal fun headersFrame(streamId: UInt, fields: Int): BytesMut {
    val block = Vec.from(listOf(0x82, 0x86, 0x84))
    // :method GET, :scheme http, :path /
    for (i in 0 until fields) {
        val name = RustAllocString.from("x-h-$i")
        block.push(0x00)
        // literal without indexing, new name
        block.push(name.len().toUByte())
        block.extendFromSlice(name.asBytes())
        block.extendFromSlice(listOf(1, 118u.toUByte()))
    }
    val frame = BytesMut.new()
    frame.putUint(block.len().toULong(), 3)
    frame.putU8(0x01)
    // HEADERS
    frame.putU8(0x04)
    // END_HEADERS
    frame.putU32(streamId)
    frame.extendFromSlice(block)
    return frame
}

internal fun decodeFields(decoder: FrameDecoder, streamId: UInt, fields: Int): HeaderMap =
    run {
        val matchVal = decodeFrame(decoder, headersFrame(streamId, fields))
        when {
            matchVal is Result.Ok && matchVal.okValue() != null && matchVal.okValue() is Frame.Headers -> {
                val okValueVal = matchVal.okValue()!!
                check(okValueVal is Frame.Headers)
                val (headers) = okValueVal
                headers.intoFields()
            }
            else -> {
                val other = matchVal
                error("unexpected $other")
            }
        }
    }

public class FramedReadInlineTests {
    @kotlin.test.Test
    public fun headerBlockReservesRecentFieldCount() {
        val decoder = FrameDecoder.new(DEFAULT_MAX_FRAME_SIZE.toInt())
        check(decodeFields(decoder, 1, 0).capacity() == 0)
        for (id in (3 until 40).stepBy(2)) {
            decodeFields(decoder, id, 20)
        }
        check(decoder.fieldsHint == 20)
        // Reserved up front, before a single field was decoded into it.
        check(decodeFields(decoder, 41, 0).capacity() >= 20)
        for (id1 in (43 until 80).stepBy(2)) {
            decodeFields(decoder, id1, 1000)
        }
        check(decoder.fieldsHint == MAX_FIELDS_HINT)
    }
}
