// port-lint: tests hpack/decoder.rs
package io.github.kotlinmania.h2.hpack.decoder

import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.hpack.header.Header
import io.github.kotlinmania.h2.hpack.huffman.encode.encode
import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.io.cursor.Cursor
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.ops.controlflow.ControlFlow
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

internal fun huffEncode(src: List<UByte>): BytesMut {
    val buf = BytesMut.new()
    encode(src, buf)
    return buf
}

public class DecoderInlineTests {
    @kotlin.test.Test
    public fun testPeekU8() {
        val b = 0xff
        val buf = Cursor.new(Vec.from(listOf(b)))
        check(peekU8(buf) == b)
        check(buf.getU8() == b)
        check(peekU8(buf) == null)
    }

    @kotlin.test.Test
    public fun testDecodeStringEmpty() {
        val de = Decoder.new(0)
        val buf = BytesMut.new()
        val err = de.decodeString(Cursor.new(buf)).unwrapErr()
        check(err == DecoderError.NeedMore(NeedMore.UnexpectedEndOfStream))
    }

    @kotlin.test.Test
    public fun testDecodeEmpty() {
        val de = Decoder.new(0)
        val buf = BytesMut.new()
        de.decode(Cursor.new(buf), { ControlFlow.Continue<Unit, Unit>(Unit) }).unwrap()
    }

    @kotlin.test.Test
    public fun testDecodeIndexedLargerThanTable() {
        val de = Decoder.new(0)
        val buf = BytesMut.new()
        buf.extend(listOf(0x40, 0x80 or 2))
        buf.extend(huffEncode("foo".encodeToByteArray().map { it.toUByte() }))
        buf.extend(listOf(0x80 or 3))
        buf.extend(huffEncode("bar".encodeToByteArray().map { it.toUByte() }))
        val res = Vec.new()
        de
            .decode(Cursor.new(buf), { h ->
                res.push(h)
                ControlFlow.Continue<Unit, Unit>(Unit)
            })
            .unwrap()
        check(res.len() == 1)
        check(de.table.size() == 0)
        when (val matchVal = res.get(0)) {
            is Header.Field -> {
                val name = matchVal.name
                val value = matchVal.value
                check(name == "foo")
                check(value == "bar")
            }
            else -> error("panic")
        }
    }

    @kotlin.test.Test
    public fun testDecodeContinuationHeaderWithNonHuffEncodedName() {
        val de = Decoder.new(0)
        val value = huffEncode("bar".encodeToByteArray().map { it.toUByte() })
        val buf = BytesMut.new()
        // header name is nonHuff encoded
        buf.extend(listOf(0x40, 3))
        buf.extend("foo".encodeToByteArray())
        // header value is partial
        buf.extend(listOf(0x80 or 3))
        buf.extend(value[0 until 1])
        val res = Vec.new()
        val e =
            de
                .decode(Cursor.new(buf), { h ->
                    res.push(h)
                    ControlFlow.Continue<Unit, Unit>(Unit)
                })
                .unwrapErr()
        // decode error because the header value is partial
        check(e == DecoderError.NeedMore(NeedMore.StringUnderflow))
        // extend buf with the remaining header value
        buf.extend(value[1 until value.size])
        de
            .decode(Cursor.new(buf), { h ->
                res.push(h)
                ControlFlow.Continue<Unit, Unit>(Unit)
            })
            .unwrap()
        check(res.len() == 1)
        check(de.table.size() == 0)
        when (val matchVal = res.get(0)) {
            is Header.Field -> {
                val name = matchVal.name
                val value1 = matchVal.value
                check(name == "foo")
                check(value1 == "bar")
            }
            else -> error("panic")
        }
    }
}
