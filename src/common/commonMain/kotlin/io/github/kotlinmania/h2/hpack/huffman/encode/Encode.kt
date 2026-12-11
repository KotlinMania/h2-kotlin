// port-lint: source hpack/huffman/encode.rs
package io.github.kotlinmania.h2.hpack.huffman.encode

import io.github.kotlinmania.bytes.buf.bufmut.BufMut
import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.hpack.huffman.table.ENCODE_CODES
import io.github.kotlinmania.h2.hpack.huffman.table.ENCODE_CODE_LENGTHS

public fun encode(src: List<UByte>, dst: BytesMut) {
    var bits = 0uL
    var bitsLen = 0
    for (b in src) {
        val nbits = ENCODE_CODE_LENGTHS[b.toInt()].toInt()
        val code = ENCODE_CODES[b.toInt()].toULong()
        bits = (bits shl nbits) or code
        bitsLen += nbits
        if (bitsLen >= 32) {
            val remaining = bitsLen - 32
            dst.putU32((bits shr remaining.toInt()).toUInt())
            bitsLen = remaining
            if (remaining == 0) {
                bits = 0uL
            } else {
                bits = bits and ((1uL shl remaining.toInt()) - 1uL)
            }
        }
    }
    if (bitsLen != 0) {
        // Pad the final byte with the EOS prefix (all ones).
        val padding = 8 - (bitsLen % 8)
        val padding1 =
            if (padding == 8) {
                0
            } else {
                padding
            }
        bits = (bits shl padding1.toInt()) or ((1uL shl padding1.toInt()) - 1uL)
        bitsLen += padding1
        while (bitsLen != 0) {
            bitsLen -= 8
            dst.putU8((bits shr bitsLen.toInt()).toUByte())
        }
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
// fn encodeInput(b: Bencher, input: &[u8]) (
// let mut encoded = BytesMut.new();
// encode(input, encoded);
//
// b.bytes = input.len() as u64;
// b.iter(|| (
// encoded.clear();
// encode(blackBox(input), encoded);
// blackBox(encoded.asRef());
// ));
// )
//
// @bench
// fn encodeShortAscii(b: Bencher) (
// encodeInput(b, b"www.example.com");
// )
//
// @bench
// fn encodeHeaderValue(b: Bencher) (
// encodeInput(
// b,
// b"text/html,application/xhtml+xml,application/xml;q=0.9;q=0.8",
// );
// )
//
// @bench
// fn encodeLongAscii(b: Bencher) (
// encodeInput(
// b,
// b"Mozilla/5.0 (Macintosh; Intel Mac OS X 10.8; rv:16.0) Gecko/20100101 Firefox/16.0",
// );
// )
//
// @bench
// fn encodeAllOctets(b: Bencher) (
// let input: Vec<_> = (0..=u8.Max).collect();
// encodeInput(b, &input);
// )
// )
//
