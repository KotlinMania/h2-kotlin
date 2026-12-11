// port-lint: source frame/headers.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2.frame.headers

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.buf.bufmut.BufMut
import io.github.kotlinmania.bytes.buf.limit.Limit
import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.ext.Protocol
import io.github.kotlinmania.h2.frame.Error
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.head.Head
import io.github.kotlinmania.h2.frame.head.Kind
import io.github.kotlinmania.h2.frame.priority.StreamDependency
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.h2.frame.util.debugFlags
import io.github.kotlinmania.h2.hpack.decoder.Decoder
import io.github.kotlinmania.h2.hpack.decoder.fromError
import io.github.kotlinmania.h2.hpack.encoder.Encoder
import io.github.kotlinmania.h2.hpack.header.BytesStr
import io.github.kotlinmania.h2.hpack.header.Header
import io.github.kotlinmania.h2.proto.streams.prioritize.advance
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.http.header.map.IntoIter
import io.github.kotlinmania.http.header.name.HeaderName
import io.github.kotlinmania.http.header.name.TE
import io.github.kotlinmania.http.header.name.TRANSFER_ENCODING
import io.github.kotlinmania.http.header.name.UPGRADE
import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.status.StatusCode
import io.github.kotlinmania.http.uri.Uri
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.io.cursor.Cursor
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.num.saturatingMul
import io.github.kotlinmania.rustlang.core.ops.controlflow.ControlFlow
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.tracing.trace

public typealias EncodeBuf = Limit<BytesMut>

public val MAX_HEADER_LIST_ABUSE_MULTIPLIER: Int = 4

/**
 * Header frame
 *
 * This could be either a request or a response.
 */
public open class Headers(
    /**
     * The ID of the stream with which this frame is associated.
     */
    internal var streamId: StreamId,
    /**
     * The stream dependency information, if any.
     */
    public var streamDep: StreamDependency?,
    /**
     * The header block fragment
     */
    public var headerBlock: HeaderBlock,
    /**
     * The associated flags
     */
    public var flags: HeadersFlag,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Headers) return false
        if (this.streamId != other.streamId) return false
        if (this.streamDep != other.streamDep) return false
        if (this.headerBlock != other.headerBlock) return false
        if (this.flags != other.flags) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.streamId.hashCode()
        result = 31 * result + (this.streamDep?.hashCode() ?: 0)
        result = 31 * result + this.headerBlock.hashCode()
        result = 31 * result + this.flags.hashCode()
        return result
    }

    // ===== impl Headers =====
    public open fun loadHpack(src: BytesMut, maxHeaderListSize: Int, decoder: Decoder): Result<Unit, Error> = this.headerBlock.load(src, maxHeaderListSize, decoder)

    public open fun streamId(): StreamId = this.streamId

    public open fun isEndHeaders(): Boolean = this.flags.isEndHeaders()

    public open fun setEndHeaders() {
        this.flags.setEndHeaders()
    }

    public open fun isEndStream(): Boolean = this.flags.isEndStream()

    public open fun setEndStream() {
        this.flags.setEndStream()
    }

    public open fun isOverSize(): Boolean = this.headerBlock.isOverSize

    public open fun intoParts(): Pair<Pseudo, HeaderMap> = Pair(this.headerBlock.pseudo, this.headerBlock.fields)

    public open fun pseudo(): Pseudo = this.headerBlock.pseudo

    /**
     * Whether it has status 1xx
     */
    public open fun isInformational(): Boolean = this.headerBlock.pseudo.isInformational()

    public open fun fields(): HeaderMap = this.headerBlock.fields

    public open fun intoFields(): HeaderMap = this.headerBlock.fields

    public open fun encode(encoder: Encoder, dst: EncodeBuf): Continuation? {
        // At this point, the `isEndHeaders` flag should always be set
        check(this.flags.isEndHeaders())
        // Get the HEADERS frame head
        val head = this.head()
        return this.headerBlock.intoEncoding(encoder).encode(head, dst, encoder, {})
    }

    public open fun head(): Head = Head.new(Kind.Headers, UByte.from(this.flags), this.streamId)

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        val builder = debugStructNew(f, "Headers")
        builder.field("stream_id", this.streamId).field("flags", this.flags)
        when (val matchVal = this.headerBlock.pseudo.protocol) {
            null -> {}
            else -> {
                val protocol = matchVal
                builder.field("protocol", protocol)
            }
        }
        when (val matchVal1 = this.streamDep) {
            null -> {}
            else -> {
                val dep = matchVal1
                builder.field("stream_dep", dep)
            }
        }
        // `fields` and `pseudo` purposefully not included
        return run {
            builder.finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }
    }

    public companion object {
        /**
         * Create a new HEADERS frame
         */
        public fun new(streamId: StreamId, pseudo: Pseudo, fields: HeaderMap): Headers = Headers(streamId = streamId, streamDep = null, headerBlock = HeaderBlock(fieldSize = calculateHeadermapSize(fields), fields = fields, isOverSize = false, pseudo = pseudo), flags = HeadersFlag.default())

        public fun trailers(streamId: StreamId, fields: HeaderMap): Headers {
            var flags = HeadersFlag.default()
            flags.setEndStream()
            return Headers(streamId = streamId, streamDep = null, headerBlock = HeaderBlock(fieldSize = calculateHeadermapSize(fields), fields = fields, isOverSize = false, pseudo = Pseudo.default()), flags = flags)
        }

        /**
         * Loads the header frame but doesn't actually do HPACK decoding.
         *
         * HPACK decoding is done in the `loadHpack` step.
         */
        public fun load(head: Head, src: BytesMut, capacity: Int): Result<Pair<Headers, BytesMut>, Error> {
            val flags = HeadersFlag(head.flag())
            var pad = 0
            trace("loading headers; flags={:?}", flags)
            if (head.streamId().isZero()) {
                return Result.Err<Pair<Headers, BytesMut>, Error>(Error.InvalidStreamId)
            }
            // Read the padding length
            if (flags.isPadded()) {
                if (src.isEmpty()) {
                    return Result.Err<Pair<Headers, BytesMut>, Error>(Error.MalformedMessage)
                }
                pad = src[0].toInt()
                // Drop the padding
                src.advance(1)
            }
            // Read the stream dependency
            val streamDep1 =
                if (flags.isPriority()) {
                    if (src.len() < 5) {
                        return Result.Err<Pair<Headers, BytesMut>, Error>(Error.MalformedMessage)
                    }
                    val streamDep = when (val tryResult = StreamDependency.load(src[0 until 5])) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Pair<Headers, BytesMut>, Error>(tryResult.errValue()) }
                    if (streamDep.dependencyId() == head.streamId()) {
                        return Result.Err<Pair<Headers, BytesMut>, Error>(Error.InvalidDependencyId)
                    }
                    // Drop the next 5 bytes
                    src.advance(5)
                    streamDep
                } else {
                    null
                }
            if (pad > 0) {
                if (pad > src.len()) {
                    return Result.Err<Pair<Headers, BytesMut>, Error>(Error.TooMuchPadding)
                }
                val len = src.len() - pad
                src.truncate(len)
            }
            val headers = Headers(streamId = head.streamId(), streamDep = streamDep1, headerBlock = HeaderBlock(fields = HeaderMap.withCapacity(capacity), fieldSize = 0, isOverSize = false, pseudo = Pseudo.default()), flags = flags)
            return Result.Ok<Pair<Headers, BytesMut>, Error>(Pair(headers, src))
        }
    }
}

public open class HeadersFlag(
    public var value: UByte,
) {
    public var field0: UByte
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): HeadersFlag = HeadersFlag(value)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is HeadersFlag) return false
        if (this.value != other.value) return false
        return true
    }

    override fun hashCode(): Int = this.value.hashCode()

    // ===== impl HeadersFlag =====
    public open fun isEndStream(): Boolean = this.value and END_STREAM == END_STREAM

    public open fun setEndStream() {
        this.value = this.value or END_STREAM
    }

    public open fun isEndHeaders(): Boolean = this.value and END_HEADERS == END_HEADERS

    public open fun setEndHeaders() {
        this.value = this.value or END_HEADERS
    }

    public open fun isPadded(): Boolean = this.value and PADDED == PADDED

    public open fun isPriority(): Boolean = this.value and PRIORITY == PRIORITY

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        debugFlags(fmt, this.value)
            .flagIf(this.isEndHeaders(), "END_HEADERS")
            .flagIf(this.isEndStream(), "END_STREAM")
            .flagIf(this.isPadded(), "PADDED")
            .flagIf(this.isPriority(), "PRIORITY")
            .finish()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<HeadersFlag> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "HeadersFlag",
                    fields = listOf(
                        FieldSpec("value", 1L, 1L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    HeadersFlag(
                        (PrimitiveLayouts.U8).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U8).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<HeadersFlag> = TYPE_LAYOUT

        public fun empty(): HeadersFlag = HeadersFlag(0u.toUByte())

        public fun load(bits: UByte): HeadersFlag = HeadersFlag(bits and ALL)

        /**
         * Returns a `HeadersFlag` value with `END_HEADERS` set.
         */
        public fun default(): HeadersFlag = HeadersFlag(END_HEADERS)
    }
}

public open class PushPromise(
    /**
     * The ID of the stream with which this frame is associated.
     */
    internal var streamId: StreamId,
    /**
     * The ID of the stream being reserved by this PushPromise.
     */
    internal var promisedId: StreamId,
    /**
     * The header block fragment
     */
    public var headerBlock: HeaderBlock,
    /**
     * The associated flags
     */
    public var flags: PushPromiseFlag,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is PushPromise) return false
        if (this.streamId != other.streamId) return false
        if (this.promisedId != other.promisedId) return false
        if (this.headerBlock != other.headerBlock) return false
        if (this.flags != other.flags) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.streamId.hashCode()
        result = 31 * result + this.promisedId.hashCode()
        result = 31 * result + this.headerBlock.hashCode()
        result = 31 * result + this.flags.hashCode()
        return result
    }

    public open fun fields(): HeaderMap = this.headerBlock.fields

    public open fun loadHpack(src: BytesMut, maxHeaderListSize: Int, decoder: Decoder): Result<Unit, Error> = this.headerBlock.load(src, maxHeaderListSize, decoder)

    public open fun streamId(): StreamId = this.streamId

    public open fun promisedId(): StreamId = this.promisedId

    public open fun isEndHeaders(): Boolean = this.flags.isEndHeaders()

    public open fun setEndHeaders() {
        this.flags.setEndHeaders()
    }

    public open fun isOverSize(): Boolean = this.headerBlock.isOverSize

    public open fun encode(encoder: Encoder, dst: EncodeBuf): Continuation? {
        // At this point, the `isEndHeaders` flag should always be set
        check(this.flags.isEndHeaders())
        val head = this.head()
        val promisedId = this.promisedId
        return this.headerBlock.intoEncoding(encoder).encode(head, dst, encoder, { dst1 ->
            dst1.putU32(promisedId.into())
        })
    }

    public open fun head(): Head = Head.new(Kind.PushPromise, fromUByte(this.flags), this.streamId)

    /**
     * Consume `self`, returning the parts of the frame
     */
    public open fun intoParts(): Pair<Pseudo, HeaderMap> = Pair(this.headerBlock.pseudo, this.headerBlock.fields)

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            debugStructNew(f, "PushPromise")
                .field("stream_id", this.streamId)
                .field("promised_id", this.promisedId)
                .field("flags", this.flags)
                .finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public companion object {
        public fun new(streamId: StreamId, promisedId: StreamId, pseudo: Pseudo, fields: HeaderMap): PushPromise = PushPromise(flags = PushPromiseFlag.default(), headerBlock = HeaderBlock(fieldSize = calculateHeadermapSize(fields), fields = fields, isOverSize = false, pseudo = pseudo), promisedId = promisedId, streamId = streamId)

        public fun validateRequest(req: Request<Unit>): Result<Unit, PushPromiseHeaderError> {
            // The spec has some requirements for promised request headers
            // [https://httpwg.org/specs/rfc7540.html#PushRequests]
            // A promised request "that indicates the presence of a request body
            // MUST reset the promised stream with a stream error"
            for (contentLength in req.headers().getAll(io.github.kotlinmania.http.header.ContentLength)) {
                val parsedLength = parseU64(contentLength.encodeToByteArray().map { it.toUByte() })
                if (!(parsedLength).rustEquals(Result.Ok<ULong, ParseU64Error>(0uL))) {
                    return Result.Err<Unit, PushPromiseHeaderError>(PushPromiseHeaderError.InvalidContentLength(parsedLength))
                }
            }
            // "The server MUST include a method in the :method pseudo-header field
            // that is safe and cacheable"
            if (!PushPromise.safeAndCacheable(req.method())) {
                return Result.Err<Unit, PushPromiseHeaderError>(PushPromiseHeaderError.NotSafeAndCacheable)
            }
            return Result.Ok<Unit, PushPromiseHeaderError>(Unit)
        }

        public fun safeAndCacheable(method: Method): Boolean {
            // Cacheable: https://httpwg.org/specs/rfc7231.html#cacheable.methods
            // Safe: https://httpwg.org/specs/rfc7231.html#safe.methods
            return method == Method.GET || method == Method.HEAD
        }

        /**
         * Loads the push promise frame but doesn't actually do HPACK decoding.
         *
         * HPACK decoding is done in the `loadHpack` step.
         */
        public fun load(head: Head, src: BytesMut, capacity: Int): Result<Pair<PushPromise, BytesMut>, Error> {
            val flags = PushPromiseFlag(head.flag())
            var pad = 0
            if (head.streamId().isZero()) {
                return Result.Err<Pair<PushPromise, BytesMut>, Error>(Error.InvalidStreamId)
            }
            // Read the padding length
            if (flags.isPadded()) {
                if (src.isEmpty()) {
                    return Result.Err<Pair<PushPromise, BytesMut>, Error>(Error.MalformedMessage)
                }
                // Note: Ensure payload is sized correctly
                pad = src[0].toInt()
                // Drop the padding
                src.advance(1)
            }
            if (src.len() < 5) {
                return Result.Err<Pair<PushPromise, BytesMut>, Error>(Error.MalformedMessage)
            }
            val (promisedId, _) = StreamId.parse(src[0 until 4])
            // Drop promisedId bytes
            src.advance(4)
            if (pad > 0) {
                if (pad > src.len()) {
                    return Result.Err<Pair<PushPromise, BytesMut>, Error>(Error.TooMuchPadding)
                }
                val len = src.len() - pad
                src.truncate(len)
            }
            val frame = PushPromise(flags = flags, headerBlock = HeaderBlock(fields = HeaderMap.withCapacity(capacity), fieldSize = 0, isOverSize = false, pseudo = Pseudo.default()), promisedId = promisedId, streamId = head.streamId())
            return Result.Ok<Pair<PushPromise, BytesMut>, Error>(Pair(frame, src))
        }
    }
}

public open class PushPromiseFlag(
    public var value: UByte,
) {
    public var field0: UByte
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): PushPromiseFlag = PushPromiseFlag(value)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is PushPromiseFlag) return false
        if (this.value != other.value) return false
        return true
    }

    override fun hashCode(): Int = this.value.hashCode()

    // ===== impl PushPromiseFlag =====
    public open fun isEndHeaders(): Boolean = this.value and END_HEADERS == END_HEADERS

    public open fun setEndHeaders() {
        this.value = this.value or END_HEADERS
    }

    public open fun isPadded(): Boolean = this.value and PADDED == PADDED

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        debugFlags(fmt, this.value)
            .flagIf(this.isEndHeaders(), "END_HEADERS")
            .flagIf(this.isPadded(), "PADDED")
            .finish()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<PushPromiseFlag> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "PushPromiseFlag",
                    fields = listOf(
                        FieldSpec("value", 1L, 1L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    PushPromiseFlag(
                        (PrimitiveLayouts.U8).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.U8).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<PushPromiseFlag> = TYPE_LAYOUT

        public fun empty(): PushPromiseFlag = PushPromiseFlag(0u.toUByte())

        public fun load(bits: UByte): PushPromiseFlag = PushPromiseFlag(bits and ALL)

        /**
         * Returns a `PushPromiseFlag` value with `END_HEADERS` set.
         */
        public fun default(): PushPromiseFlag = PushPromiseFlag(END_HEADERS)
    }
}

public open class Continuation(
    /**
     * Stream ID of continuation frame
     */
    public var streamId: StreamId,
    public var headerBlock: EncodingHeaderBlock,
) {
    override fun toString(): String = "Continuation(streamId=$streamId, headerBlock=$headerBlock)"

    // ===== impl Continuation =====
    public open fun head(): Head = Head.new(Kind.Continuation, END_HEADERS, this.streamId)

    public open fun encode(dst: EncodeBuf): Continuation? {
        // Get the CONTINUATION frame head
        val head = this.head()
        return this.headerBlock.encode(head, dst, null, {})
    }

    public companion object
}

// Note: These fields shouldn't be `public`
public open class Pseudo(
    // Request
    public var method: Method?,
    @set:kotlin.jvm.JvmName("assignSchemeField") public var scheme: BytesStr?,
    @set:kotlin.jvm.JvmName("assignAuthorityField") public var authority: BytesStr?,
    public var path: BytesStr?,
    public var protocol: Protocol?,
    // Response
    public var status: StatusCode?,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Pseudo) return false
        if (this.method != other.method) return false
        if (this.scheme != other.scheme) return false
        if (this.authority != other.authority) return false
        if (this.path != other.path) return false
        if (this.protocol != other.protocol) return false
        if (this.status != other.status) return false
        return true
    }

    override fun hashCode(): Int {
        var result = (this.method?.hashCode() ?: 0)
        result = 31 * result + (this.scheme?.hashCode() ?: 0)
        result = 31 * result + (this.authority?.hashCode() ?: 0)
        result = 31 * result + (this.path?.hashCode() ?: 0)
        result = 31 * result + (this.protocol?.hashCode() ?: 0)
        result = 31 * result + (this.status?.hashCode() ?: 0)
        return result
    }

    override fun toString(): String = "Pseudo(method=$method, scheme=$scheme, authority=$authority, path=$path, protocol=$protocol, status=$status)"

    // ===== impl Pseudo =====
    public open fun setScheme(scheme: Scheme) {
        val bytesStr =
            when (val matchVal = scheme.asStr()) {
                "http" -> BytesStr.fromStatic("http")
                "https" -> BytesStr.fromStatic("https")
                else -> {
                    val s = matchVal
                    BytesStr.from(s)
                }
            }
        this.scheme = bytesStr
    }

    public open fun setAuthority(authority: BytesStr) {
        this.authority = authority
    }

    /**
     * Whether it has status 1xx
     */
    public open fun isInformational(): Boolean = (this.status?.let({ status -> status.isInformational() }) ?: false)

    public companion object {
        public fun default(): Pseudo = Pseudo(null, null, null, null, null, null)

        public fun request(method: Method, uri: Uri, protocol: Protocol?): Pseudo {
            val parts = Uri.Parts.from(uri)
            val (scheme, path2) =
                if (method == Method.CONNECT && protocol == null) {
                    Pair(null, null)
                } else {
                    val path = parts.pathAndQuery.map({ v -> BytesStr.from(v.asStr()) }).unwrapOr(BytesStr.fromStatic(""))
                    val path1 =
                        if (!path.deref().isEmpty()) {
                            path
                        } else if (method == Method.OPTIONS) {
                            BytesStr.fromStatic("*")
                        } else {
                            BytesStr.fromStatic("/")
                        }
                    Pair(parts.scheme, path1)
                }
            val pseudo = Pseudo(method = method, scheme = null, authority = null, path = path2, protocol = protocol, status = null)
            // If the URI includes a scheme component, add it to the pseudo headers
            if (scheme != null) {
                val scheme1 = scheme
                pseudo.setScheme(scheme1)
            }
            // If the URI includes an authority component, add it to the pseudo
            // headers
            when (val matchVal = parts.authority) {
                null -> {}
                else -> {
                    val authority = matchVal
                    pseudo.setAuthority(BytesStr.from(authority.asStr()))
                }
            }
            return pseudo
        }

        public fun response(status: StatusCode): Pseudo = Pseudo(method = null, scheme = null, authority = null, path = null, protocol = null, status = status)
    }
}

public open class Iter internal constructor(
    /**
     * Pseudo headers
     */
    public var pseudo: Pseudo?,
    fieldsCtorArg: IntoIter<HeaderValue>,
) : Iterable<Header<HeaderName?>> {
    /**
     * Header fields
     */
    public var fields: IntoIter<HeaderValue> = fieldsCtorArg
        internal set

    override fun iterator(): Iterator<Header<HeaderName?>> =
        object : AbstractIterator<Header<HeaderName?>>() {
            override fun computeNext() {
                when (val v = this@Iter.next()) {
                    null -> done()
                    else -> setNext(v)
                }
            }
        }

    public open fun sizeHint(): Pair<Int, Int?> = Pair(0, null)

    override fun toString(): String = "Iter(pseudo=$pseudo, fields=$fields)"

    // ===== impl Iter =====
    public open fun next(): Header<HeaderName?>? {
        when (val matchVal = this.pseudo) {
            null -> {}
            else -> {
                val pseudo = matchVal
                when (val matchVal1 = pseudo.method.also { pseudo.method = null }) {
                    null -> {}
                    else -> {
                        val method = matchVal1
                        return Header.Method(method)
                    }
                }
                when (val matchVal2 = pseudo.scheme.also { pseudo.scheme = null }) {
                    null -> {}
                    else -> {
                        val scheme = matchVal2
                        return Header.Scheme(scheme)
                    }
                }
                when (val matchVal3 = pseudo.authority.also { pseudo.authority = null }) {
                    null -> {}
                    else -> {
                        val authority = matchVal3
                        return Header.Authority(authority)
                    }
                }
                when (val matchVal4 = pseudo.path.also { pseudo.path = null }) {
                    null -> {}
                    else -> {
                        val path = matchVal4
                        return Header.Path(path)
                    }
                }
                when (val matchVal5 = pseudo.protocol.also { pseudo.protocol = null }) {
                    null -> {}
                    else -> {
                        val protocol = matchVal5
                        return Header.Protocol(protocol)
                    }
                }
                when (val matchVal6 = pseudo.status.also { pseudo.status = null }) {
                    null -> {}
                    else -> {
                        val status = matchVal6
                        return Header.Status(status)
                    }
                }
            }
        }
        this.pseudo = null
        return this.fields.next()?.let({ (name, value) -> Field(name = name, value = value) })
    }

    public companion object {
        public operator fun invoke(
            pseudo: Pseudo?,
            fields: IntoIter<HeaderValue>,
        ): Iter = Iter(
            pseudo = pseudo,
            fieldsCtorArg = fields,
        )
    }
}

public open class HeaderBlock(
    /**
     * The decoded header fields
     */
    public var fields: HeaderMap,
    /**
     * Precomputed size of all of our header fields, for perf reasons
     */
    public var fieldSize: Int,
    /**
     * Set to true if decoding went over the max header list size.
     */
    public var isOverSize: Boolean,
    /**
     * Pseudo headers, these are broken out as they must be sent as part of the
     * headers frame.
     */
    public var pseudo: Pseudo,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is HeaderBlock) return false
        if (this.fields != other.fields) return false
        if (this.fieldSize != other.fieldSize) return false
        if (this.isOverSize != other.isOverSize) return false
        if (this.pseudo != other.pseudo) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.fields.hashCode()
        result = 31 * result + this.fieldSize.hashCode()
        result = 31 * result + this.isOverSize.hashCode()
        result = 31 * result + this.pseudo.hashCode()
        return result
    }

    override fun toString(): String = "HeaderBlock(fields=$fields, fieldSize=$fieldSize, isOverSize=$isOverSize, pseudo=$pseudo)"

    // ===== HeaderBlock =====
    public open fun load(src: BytesMut, maxHeaderListSize: Int, decoder: Decoder): Result<Unit, Error> {
        var reg = !this.fields.isEmpty()
        var malformed = false
        var headerListWayTooLarge = false
        var headersSize = this.calculateHeaderListSize()
        val maxHeaderListAbuseSize = maxHeaderListSize.saturatingMul(MAX_HEADER_LIST_ABUSE_MULTIPLIER)
        val cursor = Cursor.new(src)
        // If the header frame is malformed, we still have to continue decoding
        // the headers. A malformed header frame is a stream level error, but
        // the hpack state is connection level. In order to maintain correct
        // state for other streams, the hpack decoding process must complete.
        val res =
            decoder.decode(cursor, closure@{ header ->
    
                when (header) {
                    is Header.Field -> {
                        val name = header.name
                        val value = header.value
                        // Connection level header fields are not supported and must
                        // result in a protocol error.
                        if (name == io.github.kotlinmania.http.header.Connection || name == TRANSFER_ENCODING || name == UPGRADE || name == "keep-alive" || name == "proxy-connection") {
                            trace("load_hpack; connection level header")
                            malformed = true
                        } else if (name == TE && value != "trailers") {
                            trace("load_hpack; TE header not set to trailers; val={:?}", value)
                            malformed = true
                        } else {
                            reg = true
                            val headerSize = decodedHeaderSize(name.asStr().length, value.len())
                            headersSize += headerSize
                            if (
                                if (headersSize > maxHeaderListAbuseSize) {
                                    trace("load_hpack; header list size over abuse max")
                                    headerListWayTooLarge = true
                                    ControlFlow.Break<Unit, Unit>(Unit)
                                } else {
                                    if (headersSize >= maxHeaderListSize && !this.isOverSize) {
                                        trace("load_hpack; header list size over max")
                                        this.isOverSize = true
                                    }
                                    ControlFlow.Continue<Unit, Unit>(Unit)
                                }
                                    .isBreak()
                            ) {
                                return@closure ControlFlow.Break<Unit, Unit>(Unit)
                            }
                            if (!this.isOverSize) {
                                this.fieldSize += headerSize
                                if (this.fields.tryAppend(name, value).isErr()) {
                                    // HeaderMap capacity exceeded — treat as over-size
                                    // so the stream is rejected downstream (RST_STREAM / 431)
                                    // instead of panicking on the 24,577th unique header.
                                    this.isOverSize = true
                                }
                            }
                        }
                    }
                    is Header.Authority -> {
                        val (v) = header
                        if (reg) {
                            trace("load_hpack; header malformed -- pseudo not at head of block")
                            malformed = true
                        } else if (this.pseudo.authority != null) {
                            trace("load_hpack; header malformed -- repeated pseudo")
                            malformed = true
                        } else {
                            val value1 = v
                            headersSize += decodedHeaderSize("authority".len() + 1, value1.asStr().length)
                            if (
                                if (headersSize > maxHeaderListAbuseSize) {
                                    trace("load_hpack; header list size over abuse max")
                                    headerListWayTooLarge = true
                                    ControlFlow.Break<Unit, Unit>(Unit)
                                } else {
                                    if (headersSize >= maxHeaderListSize && !this.isOverSize) {
                                        trace("load_hpack; header list size over max")
                                        this.isOverSize = true
                                    }
                                    ControlFlow.Continue<Unit, Unit>(Unit)
                                }
                                    .isBreak()
                            ) {
                                return@closure ControlFlow.Break<Unit, Unit>(Unit)
                            }
                            if (!this.isOverSize) {
                                this.pseudo.authority = value1
                            }
                        }
                    }
                    is Header.Method -> {
                        val (v1) = header
                        if (reg) {
                            trace("load_hpack; header malformed -- pseudo not at head of block")
                            malformed = true
                        } else if (this.pseudo.method != null) {
                            trace("load_hpack; header malformed -- repeated pseudo")
                            malformed = true
                        } else {
                            val value2 = v1
                            headersSize += decodedHeaderSize("method".len() + 1, value2.asStr().length)
                            if (
                                if (headersSize > maxHeaderListAbuseSize) {
                                    trace("load_hpack; header list size over abuse max")
                                    headerListWayTooLarge = true
                                    ControlFlow.Break<Unit, Unit>(Unit)
                                } else {
                                    if (headersSize >= maxHeaderListSize && !this.isOverSize) {
                                        trace("load_hpack; header list size over max")
                                        this.isOverSize = true
                                    }
                                    ControlFlow.Continue<Unit, Unit>(Unit)
                                }
                                    .isBreak()
                            ) {
                                return@closure ControlFlow.Break<Unit, Unit>(Unit)
                            }
                            if (!this.isOverSize) {
                                this.pseudo.method = value2
                            }
                        }
                    }
                    is Header.Scheme -> {
                        val (v2) = header
                        if (reg) {
                            trace("load_hpack; header malformed -- pseudo not at head of block")
                            malformed = true
                        } else if (this.pseudo.scheme != null) {
                            trace("load_hpack; header malformed -- repeated pseudo")
                            malformed = true
                        } else {
                            val value3 = v2
                            headersSize += decodedHeaderSize("scheme".len() + 1, value3.asStr().length)
                            if (
                                if (headersSize > maxHeaderListAbuseSize) {
                                    trace("load_hpack; header list size over abuse max")
                                    headerListWayTooLarge = true
                                    ControlFlow.Break<Unit, Unit>(Unit)
                                } else {
                                    if (headersSize >= maxHeaderListSize && !this.isOverSize) {
                                        trace("load_hpack; header list size over max")
                                        this.isOverSize = true
                                    }
                                    ControlFlow.Continue<Unit, Unit>(Unit)
                                }
                                    .isBreak()
                            ) {
                                return@closure ControlFlow.Break<Unit, Unit>(Unit)
                            }
                            if (!this.isOverSize) {
                                this.pseudo.scheme = value3
                            }
                        }
                    }
                    is Header.Path -> {
                        val (v3) = header
                        if (reg) {
                            trace("load_hpack; header malformed -- pseudo not at head of block")
                            malformed = true
                        } else if (this.pseudo.path != null) {
                            trace("load_hpack; header malformed -- repeated pseudo")
                            malformed = true
                        } else {
                            val value4 = v3
                            headersSize += decodedHeaderSize("path".len() + 1, value4.asStr().length)
                            if (
                                if (headersSize > maxHeaderListAbuseSize) {
                                    trace("load_hpack; header list size over abuse max")
                                    headerListWayTooLarge = true
                                    ControlFlow.Break<Unit, Unit>(Unit)
                                } else {
                                    if (headersSize >= maxHeaderListSize && !this.isOverSize) {
                                        trace("load_hpack; header list size over max")
                                        this.isOverSize = true
                                    }
                                    ControlFlow.Continue<Unit, Unit>(Unit)
                                }
                                    .isBreak()
                            ) {
                                return@closure ControlFlow.Break<Unit, Unit>(Unit)
                            }
                            if (!this.isOverSize) {
                                this.pseudo.path = value4
                            }
                        }
                    }
                    is Header.Protocol -> {
                        val (v4) = header
                        if (reg) {
                            trace("load_hpack; header malformed -- pseudo not at head of block")
                            malformed = true
                        } else if (this.pseudo.protocol != null) {
                            trace("load_hpack; header malformed -- repeated pseudo")
                            malformed = true
                        } else {
                            val value5 = v4
                            headersSize += decodedHeaderSize("protocol".len() + 1, value5.asStr().length)
                            if (
                                if (headersSize > maxHeaderListAbuseSize) {
                                    trace("load_hpack; header list size over abuse max")
                                    headerListWayTooLarge = true
                                    ControlFlow.Break<Unit, Unit>(Unit)
                                } else {
                                    if (headersSize >= maxHeaderListSize && !this.isOverSize) {
                                        trace("load_hpack; header list size over max")
                                        this.isOverSize = true
                                    }
                                    ControlFlow.Continue<Unit, Unit>(Unit)
                                }
                                    .isBreak()
                            ) {
                                return@closure ControlFlow.Break<Unit, Unit>(Unit)
                            }
                            if (!this.isOverSize) {
                                this.pseudo.protocol = value5
                            }
                        }
                    }
                    is Header.Status -> {
                        val (v5) = header
                        if (reg) {
                            trace("load_hpack; header malformed -- pseudo not at head of block")
                            malformed = true
                        } else if (this.pseudo.status != null) {
                            trace("load_hpack; header malformed -- repeated pseudo")
                            malformed = true
                        } else {
                            val value6 = v5
                            headersSize += decodedHeaderSize("status".len() + 1, value6.asStr().length)
                            if (
                                if (headersSize > maxHeaderListAbuseSize) {
                                    trace("load_hpack; header list size over abuse max")
                                    headerListWayTooLarge = true
                                    ControlFlow.Break<Unit, Unit>(Unit)
                                } else {
                                    if (headersSize >= maxHeaderListSize && !this.isOverSize) {
                                        trace("load_hpack; header list size over max")
                                        this.isOverSize = true
                                    }
                                    ControlFlow.Continue<Unit, Unit>(Unit)
                                }
                                    .isBreak()
                            ) {
                                return@closure ControlFlow.Break<Unit, Unit>(Unit)
                            }
                            if (!this.isOverSize) {
                                this.pseudo.status = value6
                            }
                        }
                    }
                }
                ControlFlow.Continue<Unit, Unit>(Unit)
            })
        when (res) { is Result.Ok<*, *> -> {}; is Result.Err<*, *> -> {
            val e = res.errValue()
            trace("hpack decoding error; err={:?}", e)
            return Result.Err<Unit, Error>(fromError(e))
        } }
        if (headerListWayTooLarge) {
            trace("header list way too large; aborting connection")
            return Result.Err<Unit, Error>(Error.HeaderListWayTooLarge)
        }
        if (malformed) {
            trace("malformed message")
            return Result.Err<Unit, Error>(Error.MalformedMessage)
        }
        return Result.Ok<Unit, Error>(Unit)
    }

    public open fun intoEncoding(encoder: Encoder): EncodingHeaderBlock {
        var hpack = encoder.takeScratch()
        hpack.clear()
        val headers = Iter(pseudo = this.pseudo, fields = this.fields.intoIter())
        encoder.encode(headers, hpack)
        return EncodingHeaderBlock(hpack = hpack)
    }

    /**
     * Calculates the size of the currently decoded header list.
     *
     * According to http://httpwg.org/specs/rfc7540.html#SETTINGS_MAX_HEADER_LIST_SIZE
     *
     * > The value is based on the uncompressed size of header fields,
     * > including the length of the name and value in octets plus an
     * > overhead of 32 octets for each header field.
     */
    public open fun calculateHeaderListSize(): Int = (this.pseudo.method?.let({ m -> decodedHeaderSize("method".len() + 1, m.asStr().length) }) ?: 0) + (this.pseudo.scheme?.let({ m -> decodedHeaderSize("scheme".len() + 1, m.asStr().length) }) ?: 0) + (this.pseudo.status?.let({ m -> decodedHeaderSize("status".len() + 1, m.asStr().length) }) ?: 0) + (this.pseudo.authority?.let({ m -> decodedHeaderSize("authority".len() + 1, m.asStr().length) }) ?: 0) + (this.pseudo.path?.let({ m -> decodedHeaderSize("path".len() + 1, m.asStr().length) }) ?: 0) + this.fieldSize

    public companion object
}

public open class EncodingHeaderBlock(
    public var hpack: BytesMut,
) {
    override fun toString(): String = "EncodingHeaderBlock(hpack=$hpack)"

    // ===== impl EncodingHeaderBlock =====
    public open fun encode(head: Head, dst: EncodeBuf, encoder: Encoder?, f: (EncodeBuf) -> Unit): Continuation? {
        val headPos = dst.getRef().len()
        // At this point, we don't know how big the h2 frame will be.
        // So, we write the head with length 0, then write the body, and
        // finally write the length once we know the size.
        head.encode(0, dst)
        val payloadPos = dst.getRef().len()
        f(dst)
        // Now, encode the header payload
        val continuation =
            if (this.hpack.len() > dst.remainingMut()) {
                val headPart = this.hpack.splitTo(dst.remainingMut())
                dst.putSlice(headPart)
                Continuation(streamId = head.streamId(), headerBlock = this)
            } else {
                dst.putSlice(this.hpack)
                // The block is fully written, so the buffer can be reused by the
                // next frame on this connection.
                if (encoder != null) {
                    val encoder1 = encoder
                    encoder1.returnScratch(this.hpack)
                }
                null
            }
        // Compute the header block length
        val payloadLen = (dst.getRef().len() - payloadPos).toULong()
        // Write the frame length
        val payloadLenBe = run { val rawBits = payloadLen; ubyteArrayOf((rawBits shr 56).toUByte(), (rawBits shr 48).toUByte(), (rawBits shr 40).toUByte(), (rawBits shr 32).toUByte(), (rawBits shr 24).toUByte(), (rawBits shr 16).toUByte(), (rawBits shr 8).toUByte(), rawBits.toUByte()) }
        check(((payloadLenBe).sliceArray(0 until 5)).all({ b -> b == 0u.toUByte() }))
        run { val dstTmp1 = dst.getMut(); val srcTmp1 = ((payloadLenBe).sliceArray(5 until payloadLenBe.size)); for (idxTmp1 in srcTmp1.indices) dstTmp1[(headPos) + idxTmp1] = srcTmp1[idxTmp1] }
        if (continuation != null) {
            // There will be continuation frames, so the `isEndHeaders` flag
            // must be unset
            check(dst.getRef()[headPos + 4] and END_HEADERS == END_HEADERS)
            dst.getMut()[headPos + 4] -= END_HEADERS
        }
        return continuation
    }

    public companion object
}

public val END_STREAM: UByte = 0x1u.toUByte()

public val END_HEADERS: UByte = 0x4u.toUByte()

public val PADDED: UByte = 0x8u.toUByte()

public val PRIORITY: UByte = 0x20u.toUByte()

public val ALL: UByte = END_STREAM or END_HEADERS or PADDED or PRIORITY

public fun <T> fromFrameT(src: Headers): Frame<T> = Frame.Headers(src)

// ===== util =====
public open class ParseU64Error {
    override fun equals(other: Any?): Boolean = other is ParseU64Error

    override fun hashCode(): Int = 0

    override fun toString(): String = "ParseU64Error()"

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<ParseU64Error> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "ParseU64Error",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    ParseU64Error()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<ParseU64Error> = TYPE_LAYOUT
    }
}

public fun parseU64(src: List<UByte>): Result<ULong, ParseU64Error> {
    if (src.size > 19) {
        // At danger for overflow...
        return Result.Err<ULong, ParseU64Error>(ParseU64Error())
    }
    var ret = 0uL
    for (d in src) {
        if (d < 48u.toUByte() || d > 57u.toUByte()) {
            return Result.Err<ULong, ParseU64Error>(ParseU64Error())
        }
        ret *= 10uL
        ret += ((d - 48u.toUByte()).toUByte()).toULong()
    }
    return Result.Ok<ULong, ParseU64Error>(ret)
}

// ===== impl PushPromise =====
public sealed class PushPromiseHeaderError {
    public class InvalidContentLength internal constructor(valueCtorArg: Result<ULong, ParseU64Error>) : PushPromiseHeaderError() {
        public var value: Result<ULong, ParseU64Error> = valueCtorArg
            internal set

        public operator fun component1(): Result<ULong, ParseU64Error> = this.value

        public fun copy(value: Result<ULong, ParseU64Error> = this.value): InvalidContentLength = InvalidContentLength(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is InvalidContentLength) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun invoke(
                value: Result<ULong, ParseU64Error>,
            ): InvalidContentLength = InvalidContentLength(
                valueCtorArg = value,
            )
        }
    }
    public data object NotSafeAndCacheable : PushPromiseHeaderError()
}

public fun <T> fromFrameT(src: PushPromise): Frame<T> = Frame.PushPromise(src)

public fun UByte.Companion.from(src: HeadersFlag): UByte = src.value

public fun UByte.Companion.from(src: PushPromiseFlag): UByte = src.value

internal fun calculateHeadermapSize(map: HeaderMap): Int = map.iter().map({ (name, value) -> decodedHeaderSize(name.asStr().length, value.len()) }).sum()

internal fun decodedHeaderSize(name: Int, value: Int): Int = name + value + 32
