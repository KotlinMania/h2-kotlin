// port-lint: tests hpack/test/fuzz.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2.hpack.test.fuzz

import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.envlogger.tryInit
import io.github.kotlinmania.h2.hpack.decoder.Decoder
import io.github.kotlinmania.h2.hpack.encoder.Encoder
import io.github.kotlinmania.h2.hpack.header.BytesStr
import io.github.kotlinmania.h2.hpack.header.Header
import io.github.kotlinmania.h2.hpack.header.reify
import io.github.kotlinmania.http.header.Connection
import io.github.kotlinmania.http.header.ContentLength
import io.github.kotlinmania.http.header.name.ACCEPT
import io.github.kotlinmania.http.header.name.ACCEPT_CHARSET
import io.github.kotlinmania.http.header.name.ACCEPT_ENCODING
import io.github.kotlinmania.http.header.name.ACCEPT_LANGUAGE
import io.github.kotlinmania.http.header.name.ACCEPT_RANGES
import io.github.kotlinmania.http.header.name.ACCESS_CONTROL_ALLOW_CREDENTIALS
import io.github.kotlinmania.http.header.name.ACCESS_CONTROL_ALLOW_HEADERS
import io.github.kotlinmania.http.header.name.ACCESS_CONTROL_ALLOW_METHODS
import io.github.kotlinmania.http.header.name.ACCESS_CONTROL_ALLOW_ORIGIN
import io.github.kotlinmania.http.header.name.ACCESS_CONTROL_EXPOSE_HEADERS
import io.github.kotlinmania.http.header.name.ACCESS_CONTROL_MAX_AGE
import io.github.kotlinmania.http.header.name.ACCESS_CONTROL_REQUEST_HEADERS
import io.github.kotlinmania.http.header.name.ACCESS_CONTROL_REQUEST_METHOD
import io.github.kotlinmania.http.header.name.AGE
import io.github.kotlinmania.http.header.name.ALLOW
import io.github.kotlinmania.http.header.name.ALT_SVC
import io.github.kotlinmania.http.header.name.AUTHORIZATION
import io.github.kotlinmania.http.header.name.CACHE_CONTROL
import io.github.kotlinmania.http.header.name.CONTENT_DISPOSITION
import io.github.kotlinmania.http.header.name.CONTENT_ENCODING
import io.github.kotlinmania.http.header.name.CONTENT_LANGUAGE
import io.github.kotlinmania.http.header.name.CONTENT_LOCATION
import io.github.kotlinmania.http.header.name.CONTENT_RANGE
import io.github.kotlinmania.http.header.name.CONTENT_SECURITY_POLICY
import io.github.kotlinmania.http.header.name.CONTENT_SECURITY_POLICY_REPORT_ONLY
import io.github.kotlinmania.http.header.name.CONTENT_TYPE
import io.github.kotlinmania.http.header.name.COOKIE
import io.github.kotlinmania.http.header.name.DATE
import io.github.kotlinmania.http.header.name.DNT
import io.github.kotlinmania.http.header.name.ETAG
import io.github.kotlinmania.http.header.name.EXPECT
import io.github.kotlinmania.http.header.name.EXPIRES
import io.github.kotlinmania.http.header.name.FORWARDED
import io.github.kotlinmania.http.header.name.FROM
import io.github.kotlinmania.http.header.name.HOST
import io.github.kotlinmania.http.header.name.HeaderName
import io.github.kotlinmania.http.header.name.IF_MATCH
import io.github.kotlinmania.http.header.name.IF_MODIFIED_SINCE
import io.github.kotlinmania.http.header.name.IF_NONE_MATCH
import io.github.kotlinmania.http.header.name.IF_RANGE
import io.github.kotlinmania.http.header.name.IF_UNMODIFIED_SINCE
import io.github.kotlinmania.http.header.name.LAST_MODIFIED
import io.github.kotlinmania.http.header.name.LINK
import io.github.kotlinmania.http.header.name.LOCATION
import io.github.kotlinmania.http.header.name.MAX_FORWARDS
import io.github.kotlinmania.http.header.name.ORIGIN
import io.github.kotlinmania.http.header.name.PRAGMA
import io.github.kotlinmania.http.header.name.PROXY_AUTHENTICATE
import io.github.kotlinmania.http.header.name.PROXY_AUTHORIZATION
import io.github.kotlinmania.http.header.name.PUBLIC_KEY_PINS
import io.github.kotlinmania.http.header.name.PUBLIC_KEY_PINS_REPORT_ONLY
import io.github.kotlinmania.http.header.name.RANGE
import io.github.kotlinmania.http.header.name.REFERER
import io.github.kotlinmania.http.header.name.REFERRER_POLICY
import io.github.kotlinmania.http.header.name.REFRESH
import io.github.kotlinmania.http.header.name.RETRY_AFTER
import io.github.kotlinmania.http.header.name.SERVER
import io.github.kotlinmania.http.header.name.SET_COOKIE
import io.github.kotlinmania.http.header.name.STRICT_TRANSPORT_SECURITY
import io.github.kotlinmania.http.header.name.TE
import io.github.kotlinmania.http.header.name.TRAILER
import io.github.kotlinmania.http.header.name.TRANSFER_ENCODING
import io.github.kotlinmania.http.header.name.UPGRADE
import io.github.kotlinmania.http.header.name.UPGRADE_INSECURE_REQUESTS
import io.github.kotlinmania.http.header.name.USER_AGENT
import io.github.kotlinmania.http.header.name.VARY
import io.github.kotlinmania.http.header.name.VIA
import io.github.kotlinmania.http.header.name.WARNING
import io.github.kotlinmania.http.header.name.WWW_AUTHENTICATE
import io.github.kotlinmania.http.header.name.X_CONTENT_TYPE_OPTIONS
import io.github.kotlinmania.http.header.name.X_DNS_PREFETCH_CONTROL
import io.github.kotlinmania.http.header.name.X_FRAME_OPTIONS
import io.github.kotlinmania.http.header.name.X_XSS_PROTECTION
import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.status.StatusCode
import io.github.kotlinmania.quickcheck.Arbitrary
import io.github.kotlinmania.quickcheck.Gen
import io.github.kotlinmania.quickcheck.QuickCheck
import io.github.kotlinmania.quickcheck.TestResult
import io.github.kotlinmania.rand.SeedableRng
import io.github.kotlinmania.rand.distributions.Slice
import io.github.kotlinmania.rand.rng.Rng
import io.github.kotlinmania.rand.rngs.StdRng
import io.github.kotlinmania.rand.threadRng
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.string.fromUtf8String
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.intrinsics.kmPowif64
import io.github.kotlinmania.rustlang.core.io.cursor.Cursor
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.ops.controlflow.ControlFlow
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.tracing.Field

public fun interface FnCallback {
    public operator fun invoke(arg0: FuzzHpack): TestResult
}

public val MAX_CHUNK: Int = 2 * 1024

//
// // If wanting to test with a specific feed, uncomment and fill in the seed.
// @Test
// fn hpackFuzzSeeded() (
// let _ = envLogger.tryInit();
// let seed = [// fill me in];
// FuzzHpack.new(seed).run();
// )
//
public open class FuzzHpack internal constructor(
    framesCtorArg: Vec<HeaderFrame, Global>,
) : Arbitrary {
    // The set of headers to encode / decode
    public var frames: Vec<HeaderFrame, Global> = framesCtorArg
        internal set

    public open fun clone(): FuzzHpack = FuzzHpack(frames)

    override fun toString(): String = "FuzzHpack(frames=$frames)"

    public open fun run() {
        val frames = this.frames
        val expect = Vec.new<Field>(NativeHandleTypeLayout<Field>())
        val encoder = Encoder.default()
        val decoder = Decoder.default()
        for (frame in frames) {
            // build "expected" frames, such that decoding headers always
            // includes a name
            var prevName = null
            for (header in frame.headers) {
                run {
                    val matchVal = header.clone().reify()
                    when (matchVal) { is Result.Ok<*, *> -> {
                        val h = matchVal.okValue()
                        prevName = when (h) {
                            is Header.Field -> {
                                val name = h.name
                                name.clone()
                            }
                            else -> null
                        }
                        expect.push(h)
                    }; is Result.Err<*, *> -> {
                        val value = matchVal.errValue()
                        expect.push(Header.Field(name = (prevName ?: error("previous header name")), value = value))
                    } }
                }
            }
            val buf = BytesMut.new()
            when (val matchVal1 = (ArrayDeque(frame.resizes.asSlice())).maxOrNull()) {
                null -> {}
                else -> {
                    val max = matchVal1
                    decoder.queueSizeUpdate(max)
                }
            }
            // Apply resizes
            for (resize in frame.resizes) {
                encoder.updateMaxSize(resize)
            }
            encoder.encode(frame.headers, buf)
            // Decode the chunk!
            decoder.decode(Cursor.new(buf), { h1 ->
                val e = expect.remove(0)
                check(h1 == e)
                ControlFlow.Continue<Unit, Unit>(Unit)
            }).expect("full decode")
        }
        check(0 == expect.len())
    }

    public companion object {
        public operator fun invoke(
            frames: Vec<HeaderFrame, Global>,
        ): FuzzHpack = FuzzHpack(
            framesCtorArg = frames,
        )

        public fun new(seed: UByteArray): FuzzHpack {
            // Seed the RNG
            val rng = StdRng.fromSeed(seed)
            // Generates a bunch of source headers
            val source: Vec<Header<HeaderName?>, Global> = Vec.new<Header<HeaderName?>>(NativeHandleTypeLayout<Header<HeaderName?>>())
            for (unused in 0 until 2000) {
                source.push(genHeader(rng))
            }
            // Actual test run headers
            val num: Int = rng.genRange(40 until 500)
            val frames: Vec<HeaderFrame, Global> = Vec.new<HeaderFrame>(NativeHandleTypeLayout<HeaderFrame>())
            var added = 0
            val skew: Int = rng.genRange(1 until 5)
            // Rough number of headers to add
            while (added < num) {
                val frame = HeaderFrame(resizes = Vec.new<Int>(PrimitiveLayouts.I32), headers = Vec.new<Header<HeaderName?>>(NativeHandleTypeLayout<Header<HeaderName?>>()))
                when (rng.genRange(0 until 20)) {
                    0 -> {
                        // Two resizes
                        val high = rng.genRange(128 until MAX_CHUNK * 2)
                        val low = rng.genRange(0 until high)
                        frame.resizes.extend(listOf(low, high))
                    }
                    in 1..3 -> {
                        frame.resizes.push(rng.genRange(128 until MAX_CHUNK * 2))
                    }
                    else -> {}
                }
                var isNameRequired = true
                for (unused1 in 0 until rng.genRange(1 until (num - added) + 1)) {
                    val x: Double = rng.genRange(0.0 until 1.0)
                    val x1 = kmPowif64(x, skew)
                    val i = (x1 * source.len().toDouble()).coerceAtLeast(0.0).toInt()
                    val header = source.get(i)
                    when {
                        header is Header.Field && header.name == null -> {
                            if (isNameRequired) {
                                continue
                            }
                        }
                        header is Header.Field -> {
                            isNameRequired = false
                        }
                        else -> {
                            // pseudos can't be followed by a header with no name
                            isNameRequired = true
                        }
                    }
                    frame.headers.push(header.clone())
                    added += 1
                }
                frames.push(frame)
            }
            return FuzzHpack(frames = frames)
        }

        public fun arbitrary(arg0: Gen): FuzzHpack = FuzzHpack.new(threadRng().gen())
    }
}

public open class HeaderFrame internal constructor(
    resizesCtorArg: Vec<Int, Global>,
    headersCtorArg: Vec<Header<HeaderName?>, Global>,
) {
    public var resizes: Vec<Int, Global> = resizesCtorArg
        internal set

    public var headers: Vec<Header<HeaderName?>, Global> = headersCtorArg
        internal set

    public open fun clone(): HeaderFrame = HeaderFrame(resizes, headers)

    override fun toString(): String = "HeaderFrame(resizes=$resizes, headers=$headers)"

    public companion object {
        public operator fun invoke(
            resizes: Vec<Int, Global>,
            headers: Vec<Header<HeaderName?>, Global>,
        ): HeaderFrame = HeaderFrame(
            resizesCtorArg = resizes,
            headersCtorArg = headers,
        )
    }
}

internal fun genHeader(g: StdRng): Header<HeaderName?> =
    if (g.genRatio(1, 10)) {
        when (g.genRange(0u until 5u)) {
            0 -> {
                val value = genString(g, 4, 20)
                Header.Authority(toShared(value))
            }
            1 -> {
                val method =
                    when (g.genRange(0u until 6u)) {
                        0 -> Method.GET
                        1 -> Method.POST
                        2 -> Method.PUT
                        3 -> Method.PATCH
                        4 -> Method.DELETE
                        5 -> {
                            val n: Int = g.genRange(3 until 7)
                            val bytes: Vec<UByte, Global> = Vec.from((0 until n).map({ g.sample(Slice.new("ABCDEFGHIJKLMNOPQRSTUVWXYZ".encodeToByteArray()).unwrap()) }).toList(), PrimitiveLayouts.U8)
                            Method.fromBytes(bytes.asSlice()).unwrap()
                        }
                        else -> error("unreachable")
                    }
                Header.Method(method)
            }
            2 -> {
                val value1 =
                    when (g.genRange(0u until 2u)) {
                        0 -> "http"
                        1 -> "https"
                        else -> error("unreachable")
                    }
                Header.Scheme(toShared(RustAllocString.from(value1)))
            }
            3 -> {
                val value2 =
                    when (g.genRange(0u until 100u)) {
                        0 -> RustAllocString.from("/")
                        1 -> RustAllocString.from("/index.html")
                        else -> genString(g, 2, 20)
                    }
                Header.Path(toShared(value2))
            }
            4 -> {
                val status = (g.gen<UShort>() % 500) + 100
                Header.Status(StatusCode.fromU16(status).unwrap())
            }
            else -> error("unreachable")
        }
    } else {
        val name =
            if (g.genRatio(1, 10)) {
                null
            } else {
                genHeaderName(g)
            }
        val value3 = genHeaderValue(g)
        if (g.genRatio(1, 30)) {
            value3.setSensitive(true)
        }
        Header.Field(name = name, value = value3)
    }

internal fun genHeaderName(g: StdRng): HeaderName =
    if (g.genRatio(1, 2)) {
        g
            .sample(
                Slice
                    .new(listOf(
                        ACCEPT,
                        ACCEPT_CHARSET,
                        ACCEPT_ENCODING,
                        ACCEPT_LANGUAGE,
                        ACCEPT_RANGES,
                        ACCESS_CONTROL_ALLOW_CREDENTIALS,
                        ACCESS_CONTROL_ALLOW_HEADERS,
                        ACCESS_CONTROL_ALLOW_METHODS,
                        ACCESS_CONTROL_ALLOW_ORIGIN,
                        ACCESS_CONTROL_EXPOSE_HEADERS,
                        ACCESS_CONTROL_MAX_AGE,
                        ACCESS_CONTROL_REQUEST_HEADERS,
                        ACCESS_CONTROL_REQUEST_METHOD,
                        AGE,
                        ALLOW,
                        ALT_SVC,
                        AUTHORIZATION,
                        CACHE_CONTROL,
                        Connection,
                        CONTENT_DISPOSITION,
                        CONTENT_ENCODING,
                        CONTENT_LANGUAGE,
                        ContentLength,
                        CONTENT_LOCATION,
                        CONTENT_RANGE,
                        CONTENT_SECURITY_POLICY,
                        CONTENT_SECURITY_POLICY_REPORT_ONLY,
                        CONTENT_TYPE,
                        COOKIE,
                        DNT,
                        DATE,
                        ETAG,
                        EXPECT,
                        EXPIRES,
                        FORWARDED,
                        FROM,
                        HOST,
                        IF_MATCH,
                        IF_MODIFIED_SINCE,
                        IF_NONE_MATCH,
                        IF_RANGE,
                        IF_UNMODIFIED_SINCE,
                        LAST_MODIFIED,
                        LINK,
                        LOCATION,
                        MAX_FORWARDS,
                        ORIGIN,
                        PRAGMA,
                        PROXY_AUTHENTICATE,
                        PROXY_AUTHORIZATION,
                        PUBLIC_KEY_PINS,
                        PUBLIC_KEY_PINS_REPORT_ONLY,
                        RANGE,
                        REFERER,
                        REFERRER_POLICY,
                        REFRESH,
                        RETRY_AFTER,
                        SERVER,
                        SET_COOKIE,
                        STRICT_TRANSPORT_SECURITY,
                        TE,
                        TRAILER,
                        TRANSFER_ENCODING,
                        USER_AGENT,
                        UPGRADE,
                        UPGRADE_INSECURE_REQUESTS,
                        VARY,
                        VIA,
                        WARNING,
                        WWW_AUTHENTICATE,
                        X_CONTENT_TYPE_OPTIONS,
                        X_DNS_PREFETCH_CONTROL,
                        X_FRAME_OPTIONS,
                        X_XSS_PROTECTION,
                    ))
                    .unwrap(),
            )
            .clone()
    } else {
        val value = genString(g, 1, 25)
        HeaderName.fromBytes(value.asBytes()).unwrap()
    }

internal fun genHeaderValue(g: StdRng): HeaderValue {
    val value = genString(g, 0, 70)
    return HeaderValue.fromBytes(value.asBytes()).unwrap()
}

internal fun genString(g: StdRng, min: Int, max: Int): RustAllocString {
    val bytes =
        (min until max).map({
            // Chars to pick from
            g.sample(Slice.new("ABCDEFGHIJKLMNOPQRSTUVabcdefghilpqrstuvwxyz----".encodeToByteArray()).unwrap())
        })
            .collect()
    return fromUtf8String(bytes).unwrap()
}

internal fun toShared(src: RustAllocString): BytesStr = BytesStr.from(src.asStr())

public class FuzzTests {
    @kotlin.test.Test
    public fun hpackFuzz() {
        fun prop(fuzz: FuzzHpack): TestResult {
            fuzz.run()
            return TestResult.fromBool(true)
        }
        tryInit()
        QuickCheck.new().tests(100).quickcheck(((::prop as Any?) as FnCallback))
    }
}
