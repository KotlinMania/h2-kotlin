// port-lint: tests hpack/huffman/decode.rs
package io.github.kotlinmania.h2.hpack.huffman.decode

import io.github.kotlinmania.bytes.buf.bufmut.BufMut
import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.hpack.decoder.DecoderError
import io.github.kotlinmania.h2.hpack.huffman.table.ENCODE_CODES
import io.github.kotlinmania.h2.hpack.huffman.table.ENCODE_CODE_LENGTHS
import io.github.kotlinmania.rand.SeedableRng
import io.github.kotlinmania.rand.rng.Rng
import io.github.kotlinmania.rand.rngs.StdRng
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.str.rustChars

// Huffman decoding for HPACK (RFC 7541 §5.2).
//
// The decoder has a fast path which decodes 12 bits a time. The decoder
// looks the next 12 bits up in `FAST_TABLE`, which maps directly to either
// one or two symbols to decode. Since ASCII letters and digits have 5-7 bit
// codes, one lookup usually decodes two symbols at once.
//
// Two situations fall off this fast path:
//
// - Codes longer than 12 bits: control characters and bytes >= 0x80
// - The end of the input, when fewer than 12 bits remain.
//
// These are decoded by walking the generated `DECODE_TABLE` one input byte at a time.

internal fun decode(src: List<UByte>): Result<BytesMut, DecoderError> {
    val buf = BytesMut.new()
    return decode(src, buf)
}

// The simplest decoder we can write, used to double-check the real
// one: turn the input into a literal string of '0'/'1' characters and
// repeatedly strip off the first code that matches. No code is a
// prefix of another, so at most one can match. EOS (index 256) is left
// out on purpose: encoded EOS is an error per RFC 7541 §5.2.
internal fun referenceDecode(src: List<UByte>): Result<BytesMut, DecoderError> {
    // Each symbol's code as a string of '0' and '1', e.g. "11111000".
    val codes: Vec<RustAllocString, Global> =
        Vec.from(((ENCODE_CODES
            .zip(ENCODE_CODE_LENGTHS))
            .map({ (code, len) -> RustAllocString.from("$code") })).toList(), RustAllocString.TYPE_LAYOUT)
    val bits: RustAllocString = RustAllocString.from(src.map({ byte -> RustAllocString.from("$byte") }).joinToString(""))
    val decoded = BytesMut.new()
    var remainingBits: String = bits.asStr()
    while (true) {
        val matchVal = (0 until 256).find({ sym -> remainingBits.startsWith(codes.get(sym)) })
        if (matchVal == null) break
        val sym = matchVal
        decoded.putU8(sym.toUByte())
        remainingBits = remainingBits.substring(codes.get(sym).len())
    }
    // We expect anything that cannot be matched to be padding. Padding is
    // fewer than 8 bits, and all ones.
    if (remainingBits.length >= 8 || remainingBits.rustChars().any({ bit -> bit == '0' })) {
        return Result.Err<BytesMut, DecoderError>(DecoderError.InvalidHuffmanCode)
    }
    return Result.Ok<BytesMut, DecoderError>(decoded)
}

public class DecodeInlineTests {
    @kotlin.test.Test
    public fun decodeSingleByte() {
        check("o" == decode(listOf(0x3Fu.toUByte())).unwrap())
        check("0" == decode(listOf(7u.toUByte())).unwrap())
        check("A" == decode(listOf(((((0x21u.toUByte()).toUInt() shl 2).toUByte()) + 3u.toUByte()).toUByte())).unwrap())
    }

    @kotlin.test.Test
    public fun singleCharMultiByte() {
        check("#" == decode(listOf(255u.toUByte(), (160u.toUByte() + 15u.toUByte()).toUByte())).unwrap())
        check("\$" == decode(listOf(255u.toUByte(), (200u.toUByte() + 7u.toUByte()).toUByte())).unwrap())
        check("\n" == decode(listOf(255u.toUByte(), 255u.toUByte(), 255u.toUByte(), (240u.toUByte() + 3u.toUByte()).toUByte())).unwrap())
    }

    @kotlin.test.Test
    public fun multiChar() {
        check("!0" == decode(listOf(254u.toUByte(), 1u.toUByte())).unwrap())
        check(" !" == decode(listOf(0x53u.toUByte(), 0xF8u.toUByte())).unwrap())
    }

    // Random (mostly invalid) byte strings must produce identical results to reference impl
    @kotlin.test.Test
    public fun matchesReferenceOnArbitraryBytes() {
        val rng = StdRng.seedFromU64(0xdeadbeefcafe)
        for (unused in 0 until 10000) {
            val len = rng.genRange(0 until 40)
            val src: Vec<UByte, Global> = Vec.from((0 until len).map({ rng.gen() }).toList(), PrimitiveLayouts.U8)
            check((referenceDecode(src.asSlice())).rustEquals(decode(src.asSlice())))
        }
        // Bias toward high bytes to exercise long codes and EOS prefixes.
        for (unused1 in 0 until 10000) {
            val len1 = rng.genRange(0 until 40)
            val src1: Vec<UByte, Global> = Vec.from((0 until len1).map({ rng.gen<UByte>() or 0xe0 }).toList(), PrimitiveLayouts.U8)
            check((referenceDecode(src1.asSlice())).rustEquals(decode(src1.asSlice())))
        }
    }

    @kotlin.test.Test
    public fun rejectsEosAndInvalidPadding() {
        check((decode(listOf(0xffu.toUByte()))).rustEquals(Result.Err<BytesMut, DecoderError>(DecoderError.InvalidHuffmanCode)))
        check((decode(listOf(0xffu.toUByte(), 0xffu.toUByte(), 0xffu.toUByte(), 0xffu.toUByte()))).rustEquals(Result.Err<BytesMut, DecoderError>(DecoderError.InvalidHuffmanCode)))
        check((decode(listOf(0u.toUByte()))).rustEquals(Result.Err<BytesMut, DecoderError>(DecoderError.InvalidHuffmanCode)))
    }
}

//
// // uncomment to run benchmarks
// @cfg(test)
// mod bench (
// extern crate test;
//
// use test::(blackBox, Bencher);
// use super::*;
//
// use hpack.huffman.encode;
//
// fn decodeInput(b: Bencher, input: &[u8]) (
// let mut encoded = BytesMut.new();
// encode(input, encoded);
//
// let mut scratch = BytesMut.withCapacity(input.len() * 2);
// b.bytes = encoded.len() as u64;
// b.iter(|| (
// let decoded = decode(blackBox(encoded.asRef()), scratch).unwrap();
// blackBox(decoded);
// ));
// )
//
// @bench
// fn decodeShortAscii(b: Bencher) (
// decodeInput(b, b"www.example.com");
// )
//
// @bench
// fn decodeHeaderValue(b: Bencher) (
// decodeInput(
// b,
// b"text/html,application/xhtml+xml,application/xml;q=0.9;q=0.8",
// );
// )
//
// @bench
// fn decodeLongAscii(b: Bencher) (
// decodeInput(
// b,
// b"Mozilla/5.0 (Macintosh; Intel Mac OS X 10.8; rv:16.0) Gecko/20100101 Firefox/16.0",
// );
// )
//
// @bench
// fn decodeAllOctets(b: Bencher) (
// let input: Vec<_> = (0..=u8.Max).collect();
// decodeInput(b, &input);
// )
// )
//
