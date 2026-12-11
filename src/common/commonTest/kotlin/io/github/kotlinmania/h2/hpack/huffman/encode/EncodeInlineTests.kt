// port-lint: tests hpack/huffman/encode.rs
package io.github.kotlinmania.h2.hpack.huffman.encode

import io.github.kotlinmania.bytes.bytesmut.BytesMut

public class EncodeInlineTests {
    @kotlin.test.Test
    public fun encodeSingleByte() {
        val dst = BytesMut.withCapacity(1)
        encode("o".encodeToByteArray().map { it.toUByte() }, dst)
        check(dst == listOf(0x3F))
        dst.clear()
        encode("0".encodeToByteArray().map { it.toUByte() }, dst)
        check(dst == listOf(7))
        dst.clear()
        encode("A".encodeToByteArray().map { it.toUByte() }, dst)
        check(dst == listOf((0x21 shl 2) + 3))
    }

    @kotlin.test.Test
    public fun encodeRfcExample() {
        val dst = BytesMut.new()
        encode("www.example.com".encodeToByteArray().map { it.toUByte() }, dst)
        check(dst == listOf(0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b, 0xa0, 0xab, 0x90, 0xf4, 0xff))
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
