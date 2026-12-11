// port-lint: source hpack/huffman/decode.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2.hpack.huffman.decode

import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.hpack.decoder.DecoderError
import io.github.kotlinmania.h2.hpack.huffman.table.DECODE_TABLE
import io.github.kotlinmania.h2.hpack.huffman.table.ENCODE_CODES
import io.github.kotlinmania.h2.hpack.huffman.table.ENCODE_CODE_LENGTHS
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.mem.withStackFrame
import io.github.kotlinmania.rustlang.core.ptr.MutRef
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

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

// DECODE_TABLE (in the generated `table.rs`) is a series of 256-entry
// tables, walked one input byte at a time. A leaf entry (BRANCH bit clear)
// holds a decoded symbol and the number of bits its code used. A branch
// entry (BRANCH bit set) holds the index of the table for the next byte.
// No valid code leads back to table 0, so a branch to 0 means the input is
// not a valid code.
public val BRANCH: UShort = 0x8000u.toUShort()

public val TABLE_INDEX_MASK: UShort = 0x7f00u.toUShort()

public val TABLE_WIDTH: Int = 256

// Maps each possible 12-bit chunk of input to the symbol(s) it starts
// with. Entry layout (u32):
//
// bits  0..8   first decoded byte
// bits  8..16  second decoded byte (if any)
// bits 16..24  number of symbols decoded: 1, 2, or 0, where 0 means the
// code is longer than 12 bits and the slow path must run
// bits 24..32  how many of the 12 bits the decoded symbols used
public val FAST_BITS: Int = 12

public val FAST_DECODE_TABLE: UIntArray = buildFastTable()

internal fun buildFastTable(): UIntArray {
    val table = MutableList((1 shl FAST_BITS).toInt()) { 0 }
    // First fill in every index that starts with one whole code
    var a = 0
    while (a < 256) {
        val len1 = ENCODE_CODE_LENGTHS[a].toInt()
        val code1 = ENCODE_CODES[a].toULong()
        if (len1 <= FAST_BITS) {
            val rem = FAST_BITS - len1
            val base = (code1.toInt()) shl rem
            val single = (1u shl 16) or ((len1.toUInt()) shl 24) or a.toUInt()
            var i = 0
            while (i < (1 shl rem)) {
                table[base + i] = single
                i += 1
            }
        }
        a += 1
    }
    // Overwrite the indices where a second whole code fit right after the first
    var a1 = 0
    while (a1 < 256) {
        val len11 = ENCODE_CODE_LENGTHS[a1].toInt()
        val code11 = ENCODE_CODES[a1].toULong()
        // A second code needs at least 5 more bits (the shortest code)
        if (len11 + 5 <= FAST_BITS) {
            val rem1 = FAST_BITS - len11
            var b = 0
            while (b < 256) {
                val len2 = ENCODE_CODE_LENGTHS[b].toInt()
                val code2 = ENCODE_CODES[b].toULong()
                if (len2 <= rem1) {
                    val rem2 = rem1 - len2
                    val base1 = ((code11.toInt()) shl rem1) or ((code2.toInt()) shl rem2)
                    val pair = (2u shl 16) or (((len11 + len2).toUInt()) shl 24) or ((b.toUInt()) shl 8) or a1.toUInt()
                    var i1 = 0
                    while (i1 < (1 shl rem2)) {
                        table[base1 + i1] = pair
                        i1 += 1
                    }
                }
                b += 1
            }
        }
        a1 += 1
    }
    return table
}

// Decodes one code of any length by walking DECODE_TABLE one input byte at
// a time, and writes the symbol to `dst[* o]`. Used for codes longer than
// FAST_BITS bits and for the tail of the input.
//
// Inlining avoids a 35% performance regression on ASCII benchmarks.
internal fun decodeCodeSlow(acc: MutRef<ULong>, bits: MutRef<Int>, dst: MutableList<UByte>, o: MutRef<Int>): Result<Unit, DecoderError> {
    val acc1 = acc
    val bits1 = bits
    val o1 = o
    var table = 0
    while (true) {
        val e = DECODE_TABLE[table * TABLE_WIDTH + ((acc1).read() shr 56).toInt()]
        if (e and BRANCH == 0u.toUShort()) {
            val used = ((e.toUInt() shr 8).toUShort()).toInt()
            if (used > (bits1).read()) {
                return Result.Err<Unit, DecoderError>(DecoderError.InvalidHuffmanCode)
            }
            dst[(o1).read()] = e.toUByte()
            (o1).let { targetPlace -> var currentValue = targetPlace.read(); currentValue += (1); targetPlace.write(currentValue) }
            (acc1).let { targetPlace -> var currentValue = targetPlace.read(); currentValue = currentValue shl (used.toULong()); targetPlace.write(currentValue) }
            (bits1).let { targetPlace -> var currentValue = targetPlace.read(); currentValue -= (used); targetPlace.write(currentValue) }
            return Result.Ok<Unit, DecoderError>(Unit)
        }
        if ((bits1).read() < 8) {
            return Result.Err<Unit, DecoderError>(DecoderError.InvalidHuffmanCode)
        }
        table = (((e and TABLE_INDEX_MASK).toUInt() shr 8).toUShort()).toInt()
        if (table == 0) {
            return Result.Err<Unit, DecoderError>(DecoderError.InvalidHuffmanCode)
        }
        (acc1).let { targetPlace -> var currentValue = targetPlace.read(); currentValue = currentValue shl (8uL); targetPlace.write(currentValue) }
        (bits1).let { targetPlace -> var currentValue = targetPlace.read(); currentValue -= (8); targetPlace.write(currentValue) }
    }
}

// Decodes a Huffman encoded string into the provided buffer.
public fun decode(src: List<UByte>, buf: BytesMut): Result<BytesMut, DecoderError> {
    return withStackFrame { stackFrame ->
        val len = src.size
        val baseLen = buf.len()
        // Reserve the worst case output size. Every code is at least 5 bits,
        // so `len` input bytes can't decode to more than `len * 8 / 5` output
        // bytes. One more byte covers the fast path always writing two bytes
        // even when it decoded only one symbol.
        buf.resize(baseLen + len * 8 / 5 + 1, 0u.toUByte())
        val dst = buf[baseLen until buf.size]
        val localStorageL143C4 = stackFrame.alloc(PrimitiveLayouts.I32, 0)
        val localStorageL145C4 = stackFrame.alloc(PrimitiveLayouts.U64, 0uL)
        val localStorageL146C4 = stackFrame.alloc(PrimitiveLayouts.USIZE32, 0)
        var pos: Int = 0
        while (true) {
            // Fill the bit buffer. While 8 or more input bytes remain, load
            // the next 8 in one go and count as many whole bytes as fit under
            // the bits already in the buffer (bringing it to 56-63 bits). The
            // bytes that didn't fit still land in the low end of `acc`; the
            // next refill just ORs the same values over them, so no harm done.
            if (pos + 8 <= len) {
                val word =
                    run {
                        val bytesTmp0 = ((src).subList(pos, pos + 8))
                        ((bytesTmp0[0].toULong() shl 56) or (bytesTmp0[1].toULong() shl 48) or (bytesTmp0[2].toULong() shl 40) or (bytesTmp0[3].toULong() shl 32) or (bytesTmp0[4].toULong() shl 24) or (bytesTmp0[5].toULong() shl 16) or (bytesTmp0[6].toULong() shl 8) or bytesTmp0[7].toULong())
                    }
                localStorageL145C4.write(localStorageL145C4.read() or (word shr localStorageL146C4.read()))
                pos += (63 - localStorageL146C4.read()) shr 3
                // bytes now accounted for in `bits`
                localStorageL146C4.write(localStorageL146C4.read() or (56))
                // equals bits + 8 * (bytes added)
            } else {
                while (localStorageL146C4.read() <= 56 && pos < len) {
                    localStorageL145C4.write(localStorageL145C4.read() or ((src[pos].toULong()) shl (56 - localStorageL146C4.read())))
                    pos += 1
                    localStorageL146C4.write(localStorageL146C4.read() + (8))
                }
            }
            while (localStorageL146C4.read() >= FAST_BITS) {
                val entry = FAST_DECODE_TABLE[(localStorageL145C4.read() shr (64 - FAST_BITS)).toInt()]
                val count = (entry shr 16) and 0xffu
                if (count == 0u) {
                    // The next code is longer than 12 bits. Refill first if it
                    // might not be in the buffer yet (the longest code is 30
                    // bits), then decode it by walking DECODE_TABLE.
                    if (localStorageL146C4.read() < 30 && pos < len) {
                        continue
                    }
                    when (val tryResult = decodeCodeSlow(localStorageL145C4, localStorageL146C4, dst, localStorageL143C4)) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err<BytesMut, DecoderError>(tryResult.errValue())
                    }
                    continue
                }
                val consumed = (entry shr 24).toInt()
                dst[localStorageL143C4.read()] = entry.toUByte()
                dst[localStorageL143C4.read() + 1] = (entry shr 8).toUByte()
                localStorageL143C4.write(localStorageL143C4.read() + (count.toInt()))
                localStorageL145C4.write(localStorageL145C4.read() shl (consumed))
                localStorageL146C4.write(localStorageL146C4.read() - (consumed))
            }
            if (pos >= len) {
                break
            }
        }
        // Tail: the input is exhausted and fewer than 12 bits remain.
        while (localStorageL146C4.read() > 0) {
            // The encoder pads the last byte with up to 7 one-bits, which are
            // valid only between symbols. Anything else must decode.
            if (localStorageL146C4.read() < 8 && (localStorageL145C4.read() shr (64 - localStorageL146C4.read())) == (1uL shl localStorageL146C4.read()) - 1uL) {
                break
            }
            when (val tryResult = decodeCodeSlow(localStorageL145C4, localStorageL146C4, dst, localStorageL143C4)) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<BytesMut, DecoderError>(tryResult.errValue())
            }
        }
        buf.truncate(baseLen + localStorageL143C4.read())
        return Result.Ok<BytesMut, DecoderError>(buf.split())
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
