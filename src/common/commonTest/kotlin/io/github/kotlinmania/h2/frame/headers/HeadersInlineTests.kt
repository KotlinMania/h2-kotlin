// port-lint: tests frame/headers.rs
package io.github.kotlinmania.h2.frame.headers

import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.ext.Protocol
import io.github.kotlinmania.h2.frame.HEADER_LEN
import io.github.kotlinmania.h2.frame.head.Head
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.h2.hpack.decoder.Decoder
import io.github.kotlinmania.h2.hpack.encoder.Encoder
import io.github.kotlinmania.h2.hpack.header.BytesStr
import io.github.kotlinmania.h2.hpack.header.Header
import io.github.kotlinmania.h2.hpack.huffman.decode
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.http.header.name.HeaderName
import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.uri.Uri
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

internal fun huffDecode(src: List<UByte>): BytesMut {
    val buf = BytesMut.new()
    return decode(src, buf).unwrap()
}

public class HeadersInlineTests {
    @kotlin.test.Test
    public fun testNamelessHeaderAtResume() {
        val encoder = Encoder.default()
        val dst = BytesMut.new()
        val headers = Headers.new(StreamId.ZERO, Pseudo.default(), HeaderMap.fromIter(Vec.from(listOf(Pair(HeaderName.fromStatic("hello"), HeaderValue.fromStatic("world")), Pair(HeaderName.fromStatic("hello"), HeaderValue.fromStatic("zomg")), Pair(HeaderName.fromStatic("hello"), HeaderValue.fromStatic("sup"))))))
        val continuation = headers.encode(encoder, (dst).limit(HEADER_LEN + 8))!!
        check(17 == dst.len())
        check(listOf(0, 0, 8, 1, 0, 0, 0, 0, 0) == dst[0 until 9])
        check(listOf(0x40, 0x80 or 4) == dst[9 until 11])
        check("hello" == huffDecode(dst[11 until 15]))
        check(0x80 or 4 == dst[15])
        val world = dst[16 until 17].toOwned()
        dst.clear()
        check(continuation.encode((dst).limit(HEADER_LEN + 16)) == null)
        world.extendFromSlice(dst[9 until 12])
        check("world" == huffDecode(world))
        check(24 == dst.len())
        check(listOf(0, 0, 15, 9, 4, 0, 0, 0, 0) == dst[0 until 9])
        // // Next is not indexed
        check(listOf(15, 47, 0x80 or 3) == dst[12 until 15])
        check("zomg" == huffDecode(dst[15 until 18]))
        check(listOf(15, 47, 0x80 or 3) == dst[18 until 21])
        check("sup" == huffDecode(dst[21 until dst.size]))
    }

    @kotlin.test.Test
    public fun testConnectRequestPseudoHeadersOmitsPathAndScheme() {
        // CONNECT requests MUST NOT include :scheme & :path pseudo-header fields
        // See: https://datatracker.ietf.org/doc/html/rfc9113#section-8.5
        check(Pseudo.request(Method.CONNECT, Uri.fromStatic("https://example.com:8443"), null) == Unit.let { structBase0 -> Pseudo(method = Method.CONNECT.into(), scheme = structBase0.scheme, authority = BytesStr.fromStatic("example.com:8443"), path = structBase0.path, protocol = structBase0.protocol, status = structBase0.status) })
        check(Pseudo.request(Method.CONNECT, Uri.fromStatic("https://example.com/test"), null) == Unit.let { structBase1 -> Pseudo(method = Method.CONNECT.into(), scheme = structBase1.scheme, authority = BytesStr.fromStatic("example.com"), path = structBase1.path, protocol = structBase1.protocol, status = structBase1.status) })
        check(Pseudo.request(Method.CONNECT, Uri.fromStatic("example.com:8443"), null) == Unit.let { structBase2 -> Pseudo(method = Method.CONNECT.into(), scheme = structBase2.scheme, authority = BytesStr.fromStatic("example.com:8443"), path = structBase2.path, protocol = structBase2.protocol, status = structBase2.status) })
    }

    @kotlin.test.Test
    public fun testExtendedConnectRequestPseudoHeadersIncludesPathAndScheme() {
        // On requests that contain the :protocol pseudo-header field, the
        // :scheme and :path pseudo-header fields of the target URI (see
        // Section 5) MUST also be included.
        // See: https://datatracker.ietf.org/doc/html/rfc8441#section-4
        check(Pseudo.request(Method.CONNECT, Uri.fromStatic("https://example.com:8443"), Protocol.fromStatic("the-bread-protocol")) == Unit.let { structBase3 -> Pseudo(method = Method.CONNECT.into(), scheme = BytesStr.fromStatic("https"), authority = BytesStr.fromStatic("example.com:8443"), path = BytesStr.fromStatic("/"), protocol = Protocol.fromStatic("the-bread-protocol"), status = structBase3.status) })
        check(Pseudo.request(Method.CONNECT, Uri.fromStatic("https://example.com:8443/test"), Protocol.fromStatic("the-bread-protocol")) == Unit.let { structBase4 -> Pseudo(method = Method.CONNECT.into(), scheme = BytesStr.fromStatic("https"), authority = BytesStr.fromStatic("example.com:8443"), path = BytesStr.fromStatic("/test"), protocol = Protocol.fromStatic("the-bread-protocol"), status = structBase4.status) })
        check(Pseudo.request(Method.CONNECT, Uri.fromStatic("http://example.com/a/b/c"), Protocol.fromStatic("the-bread-protocol")) == Unit.let { structBase5 -> Pseudo(method = Method.CONNECT.into(), scheme = BytesStr.fromStatic("http"), authority = BytesStr.fromStatic("example.com"), path = BytesStr.fromStatic("/a/b/c"), protocol = Protocol.fromStatic("the-bread-protocol"), status = structBase5.status) })
    }

    @kotlin.test.Test
    public fun testOptionsRequestWithEmptyPathHasAsteriskAsPseudoPath() {
        // an OPTIONS request for an "http" or "https" URI that does not include a path component;
        // these MUST include a ":path" pseudo-header field with a value of '*' (see Section 7.1 of [HTTP]).
        // See: https://datatracker.ietf.org/doc/html/rfc9113#section-8.3.1
        check(Pseudo.request(Method.OPTIONS, Uri.fromStatic("example.com:8080"), null) == Unit.let { structBase6 -> Pseudo(method = Method.OPTIONS.into(), scheme = structBase6.scheme, authority = BytesStr.fromStatic("example.com:8080"), path = BytesStr.fromStatic("*"), protocol = structBase6.protocol, status = structBase6.status) })
    }

    @kotlin.test.Test
    public fun testTryAppendPreventsPanicOnMaxSizeReached() {
        val DEFAULT_MAX_HEADER_LIST_SIZE: Int = 16 shl 20
        // Verify that decoding >24,577 unique headers sets `isOverSize`
        // instead of panicking via HeaderMap.append().
        //
        // HeaderMap.MaxSize = 32,768. With 75% load factor, max entries = 24,576.
        // tryAppend returns Err(MaxSizeReached) at entry 24,577.
        // Before the fix (using append), this panicked.
        //
        // We manually construct HPACK bytes for 25,000 unique headers because
        // creating a HeaderMap with that many entries also panics on construction.
        // Build HPACK-encoded block:
        // Pseudo-headers (indexed refs to static table):
        // :method GET         → 0x82 (static index 2)
        // :scheme http        → 0x86 (static index 6)
        // :path /             → 0x84 (static index 4)
        // :authority "localhost" → literal with indexing (name index 0)
        //
        // Then 25,000 unique headers: "literal without indexing, new name"
        // 0x00 → literal without indexing, name index 0
        // <nameLen> <nameBytes>
        // <valueLen> <valueBytes>
        val numHeaders = 25000
        // Build the HPACK block
        val hpack = Vec.new<UByte>(PrimitiveLayouts.U8)
        // Pseudo-headers
        hpack.push(0x82u.toUByte())
        // :method GET (static index 2)
        hpack.push(0x86)
        // :scheme http (static index 6)
        hpack.push(0x84)
        // :path / (static index 4)
        // :authority "localhost" — literal with incremental indexing
        hpack.push(0x41)
        // literal with indexing, name index 1 (= ":authority")
        hpack.push(0x09)
        // value length 9
        hpack.extendFromSlice("localhost".encodeToByteArray())
        // 25,000 unique headers: "literal without indexing, new name"
        // Format: 0x00 + nameLen + name + valueLen + value
        for (i in 0 until numHeaders) {
            val name = RustAllocString.from("x-h-$i")
            hpack.push(0x00u.toUByte())
            // literal without indexing, name index 0
            hpack.push(name.len().toUByte())
            hpack.extendFromSlice(name.asBytes())
            hpack.push(1u.toUByte())
            // value length 1
            hpack.push(118u.toUByte())
        }
        // Build the HTTP/2 HEADERS frame: 9-byte header + HPACK payload
        val payloadLen = hpack.len()
        val frame = BytesMut.withCapacity(9 + payloadLen)
        // Frame header: 3 bytes length, 1 byte type (0x01=HEADERS), 1 byte flags, 4 bytes streamId
        frame.putU8(((payloadLen shr 16) and 0xFF).toUByte())
        frame.putU8(((payloadLen shr 8) and 0xFF).toUByte())
        frame.putU8((payloadLen and 0xFF).toUByte())
        frame.putU8(0x01)
        // type: HEADERS
        frame.putU8(0x04)
        // flags: END_HEADERS
        frame.putU32(1)
        // streamId: 1
        frame.extendFromSlice(hpack)
        // Parse the HEADERS frame
        val head = Head.parse(frame[0 until 9])
        val payload = BytesMut.from(frame[9 until frame.size])
        var (headers, hpackData) = Headers.load(head, payload, 0).unwrap()
        // hpackData contains the HPACK payload (no padding/priority in our frame)
        // Decode the HPACK block — this should NOT panic
        val decoder = Decoder.new(4096)
        // 16 MB
        headers.loadHpack(hpackData, DEFAULT_MAX_HEADER_LIST_SIZE, decoder).expect("load_hpack should return Ok")
        // Verify that isOverSize was set (tryAppend returned Err)
        check(headers.isOverSize()) { "is_over_size should be true when HeaderMap capacity is exceeded" }
    }

    @kotlin.test.Test
    public fun testNonOptionAndNonConnectRequestsIncludePathAndScheme() {
        val methods = listOf(Method.GET, Method.POST, Method.PUT, Method.DELETE, Method.HEAD, Method.PATCH, Method.TRACE)
        for (method in methods) {
            check(Pseudo.request(method.clone(), Uri.fromStatic("http://example.com:8080"), null) == Unit.let { structBase7 -> Pseudo(method = method.clone().into(), scheme = BytesStr.fromStatic("http"), authority = BytesStr.fromStatic("example.com:8080"), path = BytesStr.fromStatic("/"), protocol = structBase7.protocol, status = structBase7.status) })
            check(Pseudo.request(method.clone(), Uri.fromStatic("https://example.com/a/b/c"), null) == Unit.let { structBase8 -> Pseudo(method = method.into(), scheme = BytesStr.fromStatic("https"), authority = BytesStr.fromStatic("example.com"), path = BytesStr.fromStatic("/a/b/c"), protocol = structBase8.protocol, status = structBase8.status) })
        }
    }
}
