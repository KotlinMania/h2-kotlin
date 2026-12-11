package io.github.kotlinmania.h2.hpack.huffman

import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.hpack.huffman.encode.encode
import io.github.kotlinmania.rand.SeedableRng
import io.github.kotlinmania.rand.rng.Rng
import io.github.kotlinmania.rand.rngs.StdRng
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts

internal fun decode(src: List<UByte>): BytesMut {
    val buf = BytesMut.new()
    return decode(src, buf).unwrap()
}

public class HuffmanInlineTests {
    @kotlin.test.Test
    public fun encodeDecodeStr() {
        val DATA: List<String> =
            listOf(
                "hello world",
                ":method",
                ":scheme",
                ":authority",
                "yahoo.co.jp",
                "GET",
                "http",
                ":path",
                "/images/top/sp2/cmn/logo-ns-130528.png",
                "example.com",
                "hpack-test",
                "xxxxxxx1",
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.8; rv:16.0) Gecko/20100101 Firefox/16.0",
                "accept",
                "Accept",
                "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "cookie",
                "B=76j09a189a6h4&b=3&s=0b",
                "TE",
                "Lorem ipsum dolor sit amet, consectetur adipiscing elit. Morbi non bibendum libero. Etiam ultrices lorem ut.",
            )
        for (s in DATA) {
            val dst = BytesMut.withCapacity(s.length)
            encode(s.encodeToByteArray().map { it.toUByte() }, dst)
            val decoded = decode(dst)
            check(decoded == s.encodeToByteArray().map { it.toUByte() })
        }
    }

    @kotlin.test.Test
    public fun encodeDecodeU8() {
        val DATA: List<List<UByte>> =
            listOf(
                "\u0000".encodeToByteArray().map { it.toUByte() },
                "\u0000\u0000\u0000".encodeToByteArray().map { it.toUByte() },
                "\u0000\u0001\u0002\u0003\u0004\u0005".encodeToByteArray().map { it.toUByte() },
                "ÿø".encodeToByteArray().map { it.toUByte() },
            )
        for (s in DATA) {
            val dst = BytesMut.withCapacity(s.size)
            encode(s, dst)
            val decoded = decode(dst)
            check(decoded == s)
        }
    }

    @kotlin.test.Test
    public fun encodeDecodeAllOctets() {
        val src = (0u.toUByte()..UByte.MAX_VALUE).collect()
        val encoded = BytesMut.new()
        encode(src.asSlice(), encoded)
        check(decode(encoded) == src)
    }

    // '0' has a shortest possible code (5 bits), so all-'0' strings expand
    // the most when decoding, hitting the decoder's output reservation
    // exactly.
    @kotlin.test.Test
    public fun encodeDecodeMaxExpansion() {
        for (len in 0 until 100) {
            val src = Vec.fromElem(48u.toUByte(), len, PrimitiveLayouts.U8)
            val encoded = BytesMut.new()
            encode(src.asSlice(), encoded)
            check(decode(encoded) == (src).asSlice())
        }
    }

    // Round-trip strings of random bytes of every length
    @kotlin.test.Test
    public fun encodeDecodeRandom() {
        val rng = StdRng.seedFromU64(0x123456789abcdef)
        for (len in 0 until 600) {
            val src: Vec<UByte, Global> = Vec.from((0 until len).map({ rng.gen() }).toList(), PrimitiveLayouts.U8)
            val encoded = BytesMut.new()
            encode(src.asSlice(), encoded)
            check(decode(encoded) == (src).asSlice())
        }
    }
}
