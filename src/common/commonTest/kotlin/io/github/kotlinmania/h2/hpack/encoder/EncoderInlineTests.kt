// port-lint: tests hpack/encoder.rs
package io.github.kotlinmania.h2.hpack.encoder

import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.hpack.header.Header
import io.github.kotlinmania.h2.hpack.huffman.decode
import io.github.kotlinmania.http.*
import io.github.kotlinmania.http.header.name.HeaderName
import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

internal fun encode(e: Encoder, hdrs: Vec<Header<HeaderName?>, Global>): BytesMut {
    val dst = BytesMut.withCapacity(1024)
    e.encode(hdrs, dst)
    return dst
}

internal fun method(s: String): Header<HeaderName?> = Header.Method(Method.fromBytes(s.encodeToByteArray().map { it.toUByte() }).unwrap())

internal fun header(name: String, value: String): Header<HeaderName?> {
    val name1 = HeaderName.fromBytes(name.encodeToByteArray().map { it.toUByte() }).unwrap()
    val value1 = HeaderValue.fromBytes(value.encodeToByteArray().map { it.toUByte() }).unwrap()
    return Header.Field(name = name1, value = value1)
}

internal fun huffDecode(src: List<UByte>): BytesMut {
    val buf = BytesMut.new()
    return decode(src, buf).unwrap()
}

public class EncoderInlineTests {
    @kotlin.test.Test
    public fun testEncodeMethodGet() {
        val encoder = Encoder.default()
        val res = encode(encoder, Vec.from(listOf(method("GET")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(res == listOf(0x80 or 2))
        check(encoder.table.len() == 0)
    }

    @kotlin.test.Test
    public fun testEncodeMethodPost() {
        val encoder = Encoder.default()
        val res = encode(encoder, Vec.from(listOf(method("POST")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(res == listOf(0x80 or 3))
        check(encoder.table.len() == 0)
    }

    @kotlin.test.Test
    public fun testEncodeMethodPatch() {
        val encoder = Encoder.default()
        val res = encode(encoder, Vec.from(listOf(method("PATCH")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(res[0] == 0x40 or 2)
        // Incremental indexing w/ name pulled from table
        check(res[1] == 0x80 or 5)
        // header value w/ huffman coding
        check("PATCH" == huffDecode(res[2 until 7]))
        check(encoder.table.len() == 1)
        val res1 = encode(encoder, Vec.from(listOf(method("PATCH")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(1 shl 7 or 62 == res1[0])
        check(1 == res1.len())
    }

    @kotlin.test.Test
    public fun testEncodeIndexedNameLiteralValue() {
        val encoder = Encoder.default()
        val res = encode(encoder, Vec.from(listOf(header("content-language", "foo")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(res[0] == 0x40 or 27)
        // Indexed name
        check(res[1] == 0x80 or 2)
        // header value w/ huffman coding
        check("foo" == huffDecode(res[2 until 4]))
        // Same name, new value should still use incremental
        val res1 = encode(encoder, Vec.from(listOf(header("content-language", "bar")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(res1[0] == 0x40 or 27)
        // Indexed name
        check(res1[1] == 0x80 or 3)
        // header value w/ huffman coding
        check("bar" == huffDecode(res1[2 until 5]))
    }

    @kotlin.test.Test
    public fun testRepeatedHeadersAreIndexed() {
        val encoder = Encoder.default()
        val res = encode(encoder, Vec.from(listOf(header("foo", "hello")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(0x40, 0x80 or 2) == res[0 until 2])
        check("foo" == huffDecode(res[2 until 4]))
        check(0x80 or 4 == res[4])
        check("hello" == huffDecode(res[5 until res.size]))
        check(9 == res.len())
        check(1 == encoder.table.len())
        val res1 = encode(encoder, Vec.from(listOf(header("foo", "hello")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(0x80 or 62) == res1)
        check(encoder.table.len() == 1)
    }

    @kotlin.test.Test
    public fun testEvictingHeaders() {
        val encoder = Encoder.default()
        // Fill the table
        for (i in 0 until 64) {
            val key = RustAllocString.from("x-hello-world-$i")
            val res = encode(encoder, Vec.from(listOf(header(key.asStr(), key.asStr())), NativeHandleTypeLayout<Header<HeaderName?>>()))
            check(listOf(0x40, 0x80 or 12) == res[0 until 2])
            check(key == huffDecode(res[2 until 14]))
            check(0x80 or 12 == res[14])
            check(key == huffDecode(res[15 until res.size]))
            check(27 == res.len())
            // Make sure the header can be found...
            val res1 = encode(encoder, Vec.from(listOf(header(key.asStr(), key.asStr())), NativeHandleTypeLayout<Header<HeaderName?>>()))
            // Only check that it is found
            check(0x80 == res1[0] and 0x80)
        }
        check(4096 == encoder.table.size())
        check(64 == encoder.table.len())
        // Find existing headers
        for (i1 in 0 until 64) {
            val key1 = RustAllocString.from("x-hello-world-$i1")
            val res2 = encode(encoder, Vec.from(listOf(header(key1.asStr(), key1.asStr())), NativeHandleTypeLayout<Header<HeaderName?>>()))
            check(0x80 == res2[0] and 0x80)
        }
        // Insert a new header
        val key2 = "x-hello-world-64"
        val res3 = encode(encoder, Vec.from(listOf(header(key2, key2)), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(0x40, 0x80 or 12) == res3[0 until 2])
        check(key2 == huffDecode(res3[2 until 14]))
        check(0x80 or 12 == res3[14])
        check(key2 == huffDecode(res3[15 until res3.size]))
        check(27 == res3.len())
        check(64 == encoder.table.len())
        // Now try encoding entries that should exist in the table
        for (i2 in 1 until 65) {
            val key3 = RustAllocString.from("x-hello-world-$i2")
            val res4 = encode(encoder, Vec.from(listOf(header(key3.asStr(), key3.asStr())), NativeHandleTypeLayout<Header<HeaderName?>>()))
            check(0x80 or (61 + (65 - i2)) == res4[0])
        }
    }

    @kotlin.test.Test
    public fun testLargeHeadersAreNotIndexed() {
        val encoder = Encoder.new(128, 0)
        val key = "hello-world-hello-world-HELLO-zzz"
        val res = encode(encoder, Vec.from(listOf(header(key, key)), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(0, 0x80 or 25) == res[0 until 2])
        check(0 == encoder.table.len())
        check(0 == encoder.table.size())
    }

    @kotlin.test.Test
    public fun testSensitiveHeadersAreNeverIndexed() {
        val name = "my-password".parse().unwrap()
        var value = HeaderValue.fromBytes("12345".encodeToByteArray().map { it.toUByte() }).unwrap()
        value.setSensitive(true)
        val header = Header.Field(name = name, value = value)
        // Now, try to encode the sensitive header
        val encoder = Encoder.default()
        val res = encode(encoder, Vec.from(listOf(header), NativeHandleTypeLayout<Field>()))
        check(listOf(0x10, 0x80 or 8) == res[0 until 2])
        check("my-password" == huffDecode(res[2 until 10]))
        check(0x80 or 4 == res[10])
        check("12345" == huffDecode(res[11 until res.size]))
        // Now, try to encode a sensitive header w/ a name in the static table
        val name1 = "authorization".parse().unwrap()
        val value1 = HeaderValue.fromBytes("12345".encodeToByteArray().map { it.toUByte() }).unwrap()
        value1.setSensitive(true)
        val header1 = Header.Field(name = name1, value = value1)
        val encoder1 = Encoder.default()
        val res1 = encode(encoder1, Vec.from(listOf(header1), NativeHandleTypeLayout<Field>()))
        check(listOf(0x1F, 8) == res1[0 until 2])
        check(0x80 or 4 == res1[2])
        check("12345" == huffDecode(res1[3 until res1.size]))
        // Using the name component of a previously indexed header (without
        // sensitive flag set)
        encode(encoder1, Vec.from(listOf(header("my-password", "not-so-secret"))))
        val name2 = "my-password".parse().unwrap()
        val value2 = HeaderValue.fromBytes("12345".encodeToByteArray().map { it.toUByte() }).unwrap()
        value2.setSensitive(true)
        val header2 = Header.Field(name = name2, value = value2)
        val res2 = encode(encoder1, Vec.from(listOf(header2), NativeHandleTypeLayout<Field>()))
        check(listOf(0x1F, 47) == res2[0 until 2])
        check(0x80 or 4 == res2[2])
        check("12345" == huffDecode(res2[3 until res2.size]))
    }

    @kotlin.test.Test
    public fun testSensitiveExactDynamicMatchIsNeverIndexed() {
        val encoder = Encoder.default()
        val public = { header("my-password", "same-value") }
        val inserted = encode(encoder, Vec.from(listOf(public()), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(inserted[0] == 0x40)
        check(encoder.table.len() == 1)
        var value = HeaderValue.fromStatic("same-value")
        value.setSensitive(true)
        val sensitive = Header.Field(name = "my-password".parse().unwrap(), value = value)
        val res = encode(encoder, Vec.from(listOf(sensitive), NativeHandleTypeLayout<Field>()))
        check(res.startsWith(listOf(0x1F, 47))) { "sensitive dynamic match must be a never-indexed literal: $res" }
        check(encode(encoder, Vec.from(listOf(public()), NativeHandleTypeLayout<Header<HeaderName?>>())) == listOf(0xbe))
        check(encoder.table.len() == 1)
    }

    @kotlin.test.Test
    public fun testContentLengthValueNotIndexed() {
        val encoder = Encoder.default()
        val res = encode(encoder, Vec.from(listOf(header("content-length", "1234")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(15, 13, 0x80 or 3) == res[0 until 3])
        check("1234" == huffDecode(res[3 until res.size]))
        check(6 == res.len())
    }

    @kotlin.test.Test
    public fun testEncodingHeadersWithSameName() {
        val encoder = Encoder.default()
        val name = "hello"
        // Encode first one
        encode(encoder, Vec.from(listOf(header(name, "one")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        // Encode second one
        val res = encode(encoder, Vec.from(listOf(header(name, "two")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(0x40 or 62, 0x80 or 3) == res[0 until 2])
        check("two" == huffDecode(res[2 until res.size]))
        check(5 == res.len())
        // Encode the first one again
        val res1 = encode(encoder, Vec.from(listOf(header(name, "one")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(0x80 or 63) == res1)
        // Now the second one
        val res2 = encode(encoder, Vec.from(listOf(header(name, "two")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(0x80 or 62) == res2)
    }

    @kotlin.test.Test
    public fun testEvictingHeadersWhenMultipleOfSameNameAreInTable() {
        // The encoder only has space for 2 headers
        val encoder = Encoder.new(76, 0)
        encode(encoder, Vec.from(listOf(header("foo", "bar")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(1 == encoder.table.len())
        encode(encoder, Vec.from(listOf(header("bar", "foo")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(2 == encoder.table.len())
        // This will evict the first header, while still referencing the header
        // name
        val res = encode(encoder, Vec.from(listOf(header("foo", "baz")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(0x40 or 63, 0, 0x80 or 3) == res[0 until 3])
        check(2 == encoder.table.len())
        // Try adding the same header again
        val res1 = encode(encoder, Vec.from(listOf(header("foo", "baz")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(0x80 or 62) == res1)
        check(2 == encoder.table.len())
    }

    @kotlin.test.Test
    public fun testMaxSizeZero() {
        // Static table only
        val encoder = Encoder.new(0, 0)
        val res = encode(encoder, Vec.from(listOf(method("GET")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(res == listOf(0x80 or 2))
        check(encoder.table.len() == 0)
        val res1 = encode(encoder, Vec.from(listOf(header("foo", "bar")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(0, 0x80 or 2) == res1[0 until 2])
        check("foo" == huffDecode(res1[2 until 4]))
        check(0x80 or 3 == res1[4])
        check("bar" == huffDecode(res1[5 until 8]))
        check(0 == encoder.table.len())
        // Encode a custom value
        val res2 = encode(encoder, Vec.from(listOf(header("transfer-encoding", "chunked")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(15, 42, 0x80 or 6) == res2[0 until 3])
        check("chunked" == huffDecode(res2[3 until res2.size]))
    }

    @kotlin.test.Test
    public fun testUpdateMaxSizeCombos() {
        val encoder = Encoder.default()
        check(encoder.sizeUpdate == null)
        check(4096 == encoder.table.maxSize())
        encoder.updateMaxSize(4096)
        // Default size
        check(encoder.sizeUpdate == null)
        encoder.updateMaxSize(0)
        check(SizeUpdate.One(0) == encoder.sizeUpdate)
        encoder.updateMaxSize(100)
        check(SizeUpdate.Two(0, 100) == encoder.sizeUpdate)
        val encoder1 = Encoder.default()
        encoder1.setMaxAllowedSize(8000)
        encoder1.updateMaxSize(8000)
        check(SizeUpdate.One(8000) == encoder1.sizeUpdate)
        encoder1.updateMaxSize(100)
        check(SizeUpdate.One(100) == encoder1.sizeUpdate)
        encoder1.updateMaxSize(8000)
        check(SizeUpdate.Two(100, 8000) == encoder1.sizeUpdate)
        encoder1.updateMaxSize(4000)
        check(SizeUpdate.Two(100, 4000) == encoder1.sizeUpdate)
        encoder1.updateMaxSize(50)
        check(SizeUpdate.One(50) == encoder1.sizeUpdate)
    }

    @kotlin.test.Test
    public fun testResizingTable() {
        val encoder = Encoder.default()
        // Add a header
        encode(encoder, Vec.from(listOf(header("foo", "bar")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        encoder.updateMaxSize(1)
        check(1 == encoder.table.len())
        val res = encode(encoder, Vec.from(listOf(method("GET")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(32 or 1, 0x80 or 2) == res)
        check(0 == encoder.table.len())
        val res1 = encode(encoder, Vec.from(listOf(header("foo", "bar")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(0 == res1[0])
        encoder.updateMaxSize(100)
        val res2 = encode(encoder, Vec.from(listOf(header("foo", "bar")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(32 or 31, 69, 64) == res2[0 until 3])
        encoder.updateMaxSize(0)
        val res3 = encode(encoder, Vec.from(listOf(header("foo", "bar")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(32, 0) == res3[0 until 2])
    }

    @kotlin.test.Test
    public fun testDecreasingTableSizeWithoutEviction() {
        val encoder = Encoder.default()
        // Add a header
        encode(encoder, Vec.from(listOf(header("foo", "bar")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        encoder.updateMaxSize(100)
        check(1 == encoder.table.len())
        val res = encode(encoder, Vec.from(listOf(header("foo", "bar")), NativeHandleTypeLayout<Header<HeaderName?>>()))
        check(listOf(32 or 31, 69, 0x80 or 62) == res)
    }

    @kotlin.test.Test
    public fun testNamelessHeader() {
        val encoder = Encoder.default()
        val res = encode(encoder, Vec.from(listOf(Header.Field(name = "hello".parse().unwrap(), value = HeaderValue.fromBytes("world".encodeToByteArray().map { it.toUByte() }).unwrap()), Header.Field(name = null, value = HeaderValue.fromBytes("zomg".encodeToByteArray().map { it.toUByte() }).unwrap())), NativeHandleTypeLayout<Field>()))
        check(listOf(0x40, 0x80 or 4) == res[0 until 2])
        check("hello" == huffDecode(res[2 until 6]))
        check(0x80 or 4 == res[6])
        check("world" == huffDecode(res[7 until 11]))
        // Next is not indexed
        check(listOf(15, 47, 0x80 or 3) == res[11 until 14])
        check("zomg" == huffDecode(res[14 until res.size]))
    }

    @kotlin.test.Test
    public fun testLargeSizeUpdate() {
        val encoder = Encoder.default()
        encoder.setMaxAllowedSize(Int.MAX_VALUE)
        encoder.updateMaxSize(1912930560)
        check(SizeUpdate.One(1912930560) == encoder.sizeUpdate)
        val dst = BytesMut.withCapacity(6)
        encoder.encodeSizeUpdates(dst)
        check(listOf(63, 225, 129, 148, 144, 7) == dst)
    }

    @kotlin.test.Test
    public fun testLargeSizeUpdateIsCapped() {
        val encoder = Encoder.new(0, 0)
        encoder.updateMaxSize(1912930560)
        check(SizeUpdate.One(DEFAULT_MAX_ALLOWED_SIZE) == encoder.sizeUpdate)
        val dst = BytesMut.withCapacity(3)
        encoder.encodeSizeUpdates(dst)
        check(listOf(63, 225, 31) == dst)
        check(DEFAULT_MAX_ALLOWED_SIZE == encoder.table.maxSize())
    }

    @kotlin.test.Test
    public fun testEvictedOverflow() {
        // Not sure what the best way to do this is.
    }
}
