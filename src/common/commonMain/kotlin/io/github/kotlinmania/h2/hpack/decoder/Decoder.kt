// port-lint: source hpack/decoder.rs
package io.github.kotlinmania.h2.hpack.decoder

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.hpack.header.BytesStr
import io.github.kotlinmania.h2.hpack.header.Header
import io.github.kotlinmania.h2.hpack.header.len
import io.github.kotlinmania.h2.hpack.header.name
import io.github.kotlinmania.h2.hpack.header.new
import io.github.kotlinmania.h2.hpack.huffman.decode.decode
import io.github.kotlinmania.h2.proto.streams.prioritize.advance
import io.github.kotlinmania.h2.proto.streams.prioritize.chunk
import io.github.kotlinmania.h2.proto.streams.prioritize.remaining
import io.github.kotlinmania.http.header.name.ACCEPT
import io.github.kotlinmania.http.header.name.ACCEPT_CHARSET
import io.github.kotlinmania.http.header.name.ACCEPT_ENCODING
import io.github.kotlinmania.http.header.name.ACCEPT_LANGUAGE
import io.github.kotlinmania.http.header.name.ACCEPT_RANGES
import io.github.kotlinmania.http.header.name.ACCESS_CONTROL_ALLOW_ORIGIN
import io.github.kotlinmania.http.header.name.AGE
import io.github.kotlinmania.http.header.name.ALLOW
import io.github.kotlinmania.http.header.name.AUTHORIZATION
import io.github.kotlinmania.http.header.name.CACHE_CONTROL
import io.github.kotlinmania.http.header.name.CONTENT_DISPOSITION
import io.github.kotlinmania.http.header.name.CONTENT_ENCODING
import io.github.kotlinmania.http.header.name.CONTENT_LANGUAGE
import io.github.kotlinmania.http.header.name.CONTENT_LOCATION
import io.github.kotlinmania.http.header.name.CONTENT_RANGE
import io.github.kotlinmania.http.header.name.CONTENT_TYPE
import io.github.kotlinmania.http.header.name.COOKIE
import io.github.kotlinmania.http.header.name.DATE
import io.github.kotlinmania.http.header.name.ETAG
import io.github.kotlinmania.http.header.name.EXPECT
import io.github.kotlinmania.http.header.name.EXPIRES
import io.github.kotlinmania.http.header.name.FROM
import io.github.kotlinmania.http.header.name.HOST
import io.github.kotlinmania.http.header.name.IF_MATCH
import io.github.kotlinmania.http.header.name.IF_MODIFIED_SINCE
import io.github.kotlinmania.http.header.name.IF_NONE_MATCH
import io.github.kotlinmania.http.header.name.IF_RANGE
import io.github.kotlinmania.http.header.name.IF_UNMODIFIED_SINCE
import io.github.kotlinmania.http.header.name.InvalidHeaderName
import io.github.kotlinmania.http.header.name.LAST_MODIFIED
import io.github.kotlinmania.http.header.name.LINK
import io.github.kotlinmania.http.header.name.LOCATION
import io.github.kotlinmania.http.header.name.MAX_FORWARDS
import io.github.kotlinmania.http.header.name.PROXY_AUTHENTICATE
import io.github.kotlinmania.http.header.name.PROXY_AUTHORIZATION
import io.github.kotlinmania.http.header.name.RANGE
import io.github.kotlinmania.http.header.name.REFERER
import io.github.kotlinmania.http.header.name.REFRESH
import io.github.kotlinmania.http.header.name.RETRY_AFTER
import io.github.kotlinmania.http.header.name.SERVER
import io.github.kotlinmania.http.header.name.SET_COOKIE
import io.github.kotlinmania.http.header.name.STRICT_TRANSPORT_SECURITY
import io.github.kotlinmania.http.header.name.TRANSFER_ENCODING
import io.github.kotlinmania.http.header.name.USER_AGENT
import io.github.kotlinmania.http.header.name.VARY
import io.github.kotlinmania.http.header.name.VIA
import io.github.kotlinmania.http.header.name.WWW_AUTHENTICATE
import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.http.header.value.InvalidHeaderValue
import io.github.kotlinmania.http.method.InvalidMethod
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.status.StatusCode
import io.github.kotlinmania.rustlang.alloc.collections.vecdeque.VecDeque
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.cursor.Cursor
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.num.wrappingSub
import io.github.kotlinmania.rustlang.core.ops.controlflow.ControlFlow
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.error.Utf8Error
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.trace
import io.github.kotlinmania.tracing.traceSpan

/**
 * Decodes headers using HPACK
 */
public open class Decoder(
    // Protocol indicated that the max table size will update
    public var maxSizeUpdate: Int?,
    public var lastMaxUpdate: Int,
    public var table: Table,
    public var buffer: BytesMut,
) {
    override fun toString(): String = "Decoder(maxSizeUpdate=$maxSizeUpdate, lastMaxUpdate=$lastMaxUpdate, table=$table, buffer=$buffer)"

    // ===== impl Decoder =====

    /**
     * Queues a potential size update
     */
    public open fun queueSizeUpdate(size: Int) {
        val size1 =
            when (val matchVal = this.maxSizeUpdate) {
                null -> size
                else -> {
                    val v = matchVal
                    maxOf(v, size)
                }
            }
        this.maxSizeUpdate = size1
    }

    /**
     * Decodes the headers found in the given buffer.
     */
    public open fun decode(src: Cursor<BytesMut>, f: (Header<HeaderName>) -> ControlFlow<Unit, Unit>): Result<Unit, DecoderError> {
        var canResize = true
        when (val matchVal = this.maxSizeUpdate.also { this.maxSizeUpdate = null }) {
            null -> {}
            else -> {
                val size = matchVal
                this.lastMaxUpdate = size
            }
        }
        val span = traceSpan("hpack::decode")
        span.enter()
        trace("decode")
        while (true) {
            val matchVal1 = peekU8(src)
            if (matchVal1 == null) break
            val ty = matchVal1
            // At this point we are always at the beginning of the next block
            // within the HPACK data. The type of the block can always be
            // determined from the first byte.
            when (when (val tryResult = Representation.load(ty)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, DecoderError>(tryResult.errValue()) }) {
                Representation.Indexed -> {
                    trace(rem = src.remaining(), kind, "Indexed")
                    canResize = false
                    val entry = when (val tryResult = this.decodeIndexed(src)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, DecoderError>(tryResult.errValue()) }
                    consume(src)
                    if (f(entry).isBreak()) {
                        break
                    }
                }
                Representation.LiteralWithIndexing -> {
                    trace(rem = src.remaining(), kind, "LiteralWithIndexing")
                    canResize = false
                    val entry1 = when (val tryResult = this.decodeLiteral(src, true)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, DecoderError>(tryResult.errValue()) }
                    // Insert the header into the table
                    this.table.insert(entry1.clone())
                    consume(src)
                    if (f(entry1).isBreak()) {
                        break
                    }
                }
                Representation.LiteralWithoutIndexing -> {
                    trace(rem = src.remaining(), kind, "LiteralWithoutIndexing")
                    canResize = false
                    val entry2 = when (val tryResult = this.decodeLiteral(src, false)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, DecoderError>(tryResult.errValue()) }
                    consume(src)
                    if (f(entry2).isBreak()) {
                        break
                    }
                }
                Representation.LiteralNeverIndexed -> {
                    trace(rem = src.remaining(), kind, "LiteralNeverIndexed")
                    canResize = false
                    val entry3 = when (val tryResult = this.decodeLiteral(src, false)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, DecoderError>(tryResult.errValue()) }
                    consume(src)
                    // Note: Track that this should never be indexed
                    if (f(entry3).isBreak()) {
                        break
                    }
                }
                Representation.SizeUpdate -> {
                    trace(rem = src.remaining(), kind, "SizeUpdate")
                    if (!canResize) {
                        return Result.Err<Unit, DecoderError>(DecoderError.InvalidMaxDynamicSize)
                    }
                    // Handle the dynamic table size update
                    when (val tryResult = this.processSizeUpdate(src)) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err<Unit, DecoderError>(tryResult.errValue())
                    }
                    consume(src)
                }
            }
        }
        return Result.Ok<Unit, DecoderError>(Unit)
    }

    public open fun processSizeUpdate(buf: Cursor<BytesMut>): Result<Unit, DecoderError> {
        val newSize = when (val tryResult = decodeInt(buf, 5u.toUByte())) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, DecoderError>(tryResult.errValue()) }
        if (newSize > this.lastMaxUpdate) {
            return Result.Err<Unit, DecoderError>(DecoderError.InvalidMaxDynamicSize)
        }
        debug(from = this.table.size(), to = newSize, "Decoder changed max table size")
        this.table.setMaxSize(newSize)
        return Result.Ok<Unit, DecoderError>(Unit)
    }

    public open fun decodeIndexed(buf: Cursor<BytesMut>): Result<Header<HeaderName>, DecoderError> {
        val index = when (val tryResult = decodeInt(buf, 7u.toUByte())) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(tryResult.errValue()) }
        return this.table.get(index)
    }

    public open fun decodeLiteral(buf: Cursor<BytesMut>, index: Boolean): Result<Header<HeaderName>, DecoderError> {
        val prefix: UByte =
            if (index) {
                6u.toUByte()
            } else {
                4u.toUByte()
            }
        // Extract the table index for the name, or 0 if not indexed
        val tableIdx = when (val tryResult = decodeInt(buf, prefix)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(tryResult.errValue()) }
        // First, read the header name
        return if (tableIdx == 0) {
            val oldPos = buf.position()
            val nameMarker = when (val tryResult = this.tryDecodeString(buf)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(tryResult.errValue()) }
            val valueMarker = when (val tryResult = this.tryDecodeString(buf)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(tryResult.errValue()) }
            buf.setPosition(oldPos)
            // Read the name as a literal
            val name = nameMarker.consume(buf)
            val value = valueMarker.consume(buf)
            Header.new(name, value)
        } else {
            val e = when (val tryResult = this.table.get(tableIdx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(tryResult.errValue()) }
            val value1 = when (val tryResult = this.decodeString(buf)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(tryResult.errValue()) }
            e.name().intoEntry(value1)
        }
    }

    public open fun tryDecodeString(buf: Cursor<BytesMut>): Result<StringMarker, DecoderError> {
        val HUFF_FLAG: UByte = 0x80u.toUByte()
        val oldPos = buf.position()
        // The first bit in the first byte contains the huffman encoded flag.
        val huff =
            when (val matchVal = peekU8(buf)) {
                null -> {
                    return Result.Err<StringMarker, DecoderError>(DecoderError.NeedMore(NeedMore.UnexpectedEndOfStream))
                }
                else -> {
                    val hdr = matchVal
                    (hdr and HUFF_FLAG) == HUFF_FLAG
                }
            }
        // Decode the string length using 7 bit prefix
        val len = when (val tryResult = decodeInt(buf, 7u.toUByte())) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<StringMarker, DecoderError>(tryResult.errValue()) }
        if (len > buf.remaining()) {
            trace(len, remaining = buf.remaining(), "decode_string underflow")
            return Result.Err<StringMarker, DecoderError>(DecoderError.NeedMore(NeedMore.StringUnderflow))
        }
        val offset = (buf.position() - oldPos).toInt()
        return if (huff) {
            val ret = run {
                val raw = buf.chunk()[0 until len]
                decode(raw, this.buffer).map({ buf1 -> StringMarker(offset = offset, len = len, string = BytesMut.freeze(buf1)) })
            }
            buf.advance(len)
            ret
        } else {
            buf.advance(len)
            Result.Ok<StringMarker, DecoderError>(StringMarker(offset = offset, len = len, string = null))
        }
    }

    public open fun decodeString(buf: Cursor<BytesMut>): Result<Bytes, DecoderError> {
        val oldPos = buf.position()
        val marker = when (val tryResult = this.tryDecodeString(buf)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Bytes, DecoderError>(tryResult.errValue()) }
        buf.setPosition(oldPos)
        return Result.Ok<Bytes, DecoderError>(marker.consume(buf))
    }

    public companion object {
        /**
         * Creates a new `Decoder` with all settings set to default values.
         */
        public fun new(size: Int): Decoder = Decoder(maxSizeUpdate = null, lastMaxUpdate = size, table = Table.new(size), buffer = BytesMut.withCapacity(4096))

        public fun default(): Decoder = Decoder.new(4096)
    }
}

/**
 * Represents all errors that can be encountered while performing the decoding
 * of an HPACK header set.
 */
public sealed class DecoderError {
    public data object InvalidRepresentation : DecoderError()
    public data object InvalidIntegerPrefix : DecoderError()
    public data object InvalidTableIndex : DecoderError()
    public data object InvalidHuffmanCode : DecoderError()
    public data object InvalidUtf8 : DecoderError()
    public data object InvalidStatusCode : DecoderError()
    public data object InvalidPseudoheader : DecoderError()
    public data object InvalidMaxDynamicSize : DecoderError()
    public data object IntegerOverflow : DecoderError()
    public data class NeedMore(
        public var value: io.github.kotlinmania.h2.hpack.decoder.NeedMore,
    ) : DecoderError()

    public fun rustEquals(other: DecoderError): Boolean = this == other

    public companion object {
        // ===== impl DecoderError =====
        public fun from(arg0: Utf8Error): DecoderError {
            // Note: Better error?
            return DecoderError.InvalidUtf8
        }

        public fun from(arg0: InvalidHeaderValue): DecoderError {
            // Note: Better error?
            return DecoderError.InvalidUtf8
        }

        public fun from(arg0: InvalidHeaderName): DecoderError {
            // Note: Better error
            return DecoderError.InvalidUtf8
        }

        public fun from(arg0: InvalidMethod): DecoderError {
            // Note: Better error
            return DecoderError.InvalidUtf8
        }

        public fun from(arg0: io.github.kotlinmania.http.status.InvalidStatusCode): DecoderError {
            // Note: Better error
            return DecoderError.InvalidUtf8
        }
    }
}

public sealed class NeedMore {
    public data object UnexpectedEndOfStream : NeedMore()
    public data object IntegerUnderflow : NeedMore()
    public data object StringUnderflow : NeedMore()

    public fun rustEquals(other: NeedMore): Boolean = this == other

    private fun kmDiscriminant(): Int =
        when (this) {
            UnexpectedEndOfStream -> 0
            IntegerUnderflow -> 1
            StringUnderflow -> 2
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()
}

public sealed class Representation {
    /**
     * Indexed header field representation
     *
     * An indexed header field representation identifies an entry in either the
     * static table or the dynamic table (see Section 2.3).
     *
     * # Header encoding
     *
     * ```text
     *   0   1   2   3   4   5   6   7
     * +---+---+---+---+---+---+---+---+
     * | 1 |        Index (7+)         |
     * +---+---------------------------+
     * ```
     */
    public data object Indexed : Representation()

    /**
     * Literal Header Field with Incremental Indexing
     *
     * A literal header field with incremental indexing representation results
     * in appending a header field to the decoded header list and inserting it
     * as a new entry into the dynamic table.
     *
     * # Header encoding
     *
     * ```text
     *   0   1   2   3   4   5   6   7
     * +---+---+---+---+---+---+---+---+
     * | 0 | 1 |      Index (6+)       |
     * +---+---+-----------------------+
     * | H |     Value Length (7+)     |
     * +---+---------------------------+
     * | Value String (Length octets)  |
     * +-------------------------------+
     * ```
     */
    public data object LiteralWithIndexing : Representation()

    /**
     * Literal Header Field without Indexing
     *
     * A literal header field without indexing representation results in
     * appending a header field to the decoded header list without altering the
     * dynamic table.
     *
     * # Header encoding
     *
     * ```text
     *   0   1   2   3   4   5   6   7
     * +---+---+---+---+---+---+---+---+
     * | 0 | 0 | 0 | 0 |  Index (4+)   |
     * +---+---+-----------------------+
     * | H |     Value Length (7+)     |
     * +---+---------------------------+
     * | Value String (Length octets)  |
     * +-------------------------------+
     * ```
     */
    public data object LiteralWithoutIndexing : Representation()

    /**
     * Literal Header Field Never Indexed
     *
     * A literal header field never-indexed representation results in appending
     * a header field to the decoded header list without altering the dynamic
     * table. Intermediaries MUST use the same representation for encoding this
     * header field.
     *
     * ```text
     *   0   1   2   3   4   5   6   7
     * +---+---+---+---+---+---+---+---+
     * | 0 | 0 | 0 | 1 |  Index (4+)   |
     * +---+---+-----------------------+
     * | H |     Value Length (7+)     |
     * +---+---------------------------+
     * | Value String (Length octets)  |
     * +-------------------------------+
     * ```
     */
    public data object LiteralNeverIndexed : Representation()

    /**
     * Dynamic Table Size Update
     *
     * A dynamic table size update signals a change to the size of the dynamic
     * table.
     *
     * # Header encoding
     *
     * ```text
     *   0   1   2   3   4   5   6   7
     * +---+---+---+---+---+---+---+---+
     * | 0 | 0 | 1 |   Max size (5+)   |
     * +---+---------------------------+
     * ```
     */
    public data object SizeUpdate : Representation()

    private fun kmDiscriminant(): Int =
        when (this) {
            Indexed -> 0
            LiteralWithIndexing -> 1
            LiteralWithoutIndexing -> 2
            LiteralNeverIndexed -> 3
            SizeUpdate -> 4
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()

    public companion object {
        // ===== impl Representation =====
        public fun load(byte: UByte): Result<Representation, DecoderError> {
            val INDEXED: UByte = 0x80u.toUByte()
            val LITERAL_WITH_INDEXING: UByte = 0x40u.toUByte()
            val LITERAL_WITHOUT_INDEXING: UByte = 0xF0u.toUByte()
            val LITERAL_NEVER_INDEXED: UByte = 0x10u.toUByte()
            val SIZE_UPDATE_MASK: UByte = 0xE0u.toUByte()
            val SIZE_UPDATE: UByte = 0x20u.toUByte()
            // Note: What did I even write here?
            return if (byte and INDEXED == INDEXED) {
                Result.Ok<Representation, DecoderError>(Representation.Indexed)
            } else if (byte and LITERAL_WITH_INDEXING == LITERAL_WITH_INDEXING) {
                Result.Ok<Representation, DecoderError>(Representation.LiteralWithIndexing)
            } else if (byte and LITERAL_WITHOUT_INDEXING == 0u.toUByte()) {
                Result.Ok<Representation, DecoderError>(Representation.LiteralWithoutIndexing)
            } else if (byte and LITERAL_WITHOUT_INDEXING == LITERAL_NEVER_INDEXED) {
                Result.Ok<Representation, DecoderError>(Representation.LiteralNeverIndexed)
            } else if (byte and SIZE_UPDATE_MASK == SIZE_UPDATE) {
                Result.Ok<Representation, DecoderError>(Representation.SizeUpdate)
            } else {
                Result.Err<Representation, DecoderError>(DecoderError.InvalidRepresentation)
            }
        }
    }
}

public open class Table internal constructor(
    entriesCtorArg: VecDeque<Header<HeaderName>, io.github.kotlinmania.rustlang.alloc.alloc.Global>,
    internal var size: Int,
    @set:kotlin.jvm.JvmName("assignMaxSizeField") public var maxSize: Int,
) {
    public var entries: VecDeque<Header<HeaderName>, io.github.kotlinmania.rustlang.alloc.alloc.Global> = entriesCtorArg
        internal set

    override fun toString(): String = "Table(entries=$entries, size=$size, maxSize=$maxSize)"

    // ===== impl Table =====
    public open fun size(): Int = this.size

    /**
     * Returns the entry located at the given index.
     *
     * The table is 1-indexed and constructed in such a way that the first
     * entries belong to the static table, followed by entries in the dynamic
     * table. They are merged into a single index address space, though.
     *
     * This is according to the [HPACK spec, section 2.3.3.]
     * (http://http2.github.io/http2-spec/compression.html#index.address.space)
     */
    public open fun get(index: Int): Result<Header<HeaderName>, DecoderError> {
        if (index == 0) {
            return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.InvalidTableIndex)
        }
        if (index <= 61) {
            return Result.Ok<Header<HeaderName>, DecoderError>(getStatic(index))
        }
        // Convert the index for lookup in the entries structure.
        return when (val matchVal = this.entries.get(index - 62)) {
            null -> Result.Err<Header<HeaderName>, DecoderError>(DecoderError.InvalidTableIndex)
            else -> {
                val e = matchVal
                Result.Ok<Header<HeaderName>, DecoderError>(e.clone())
            }
        }
    }

    public open fun insert(entry: Header<HeaderName>) {
        val len = entry.len()
        this.reserve(len)
        if (this.size + len <= this.maxSize) {
            this.size += len
            // Track the entry
            this.entries.pushFront(entry)
        }
    }

    public open fun setMaxSize(size: Int) {
        this.maxSize = size
        // Make the table size fit within the new constraints.
        this.consolidate()
    }

    public open fun reserve(size: Int) {
        while (this.size + size > this.maxSize) {
            when (val matchVal = this.entries.popBack()) {
                null -> {
                    return
                }
                else -> {
                    val last = matchVal
                    this.size -= last.len()
                }
            }
        }
    }

    public open fun consolidate() {
        while (this.size > this.maxSize) {
            run {
                val last =
                    when (val matchVal = this.entries.back()) {
                        null -> {
                            // Can never happen as the size of the table must reach
                            // 0 by the time we've exhausted all elements.
                            error("Size of table != 0, but no headers left!")
                        }
                        else -> {
                            val x = matchVal
                            x
                        }
                    }
                this.size -= last.len()
            }
            this.entries.popBack()
        }
    }

    public companion object {
        public operator fun invoke(
            entries: VecDeque<Header<HeaderName>, io.github.kotlinmania.rustlang.alloc.alloc.Global>,
            size: Int,
            maxSize: Int,
        ): Table = Table(
            entriesCtorArg = entries,
            size = size,
            maxSize = maxSize,
        )

        public fun new(maxSize: Int): Table = Table(entries = VecDeque.new<Header<HeaderName>>(NativeHandleTypeLayout<Header<HeaderName>>()), size = 0, maxSize = maxSize)
    }
}

public open class StringMarker(
    public var offset: Int,
    public var len: Int,
    public var string: Bytes?,
) {
    public open fun consume(buf: Cursor<BytesMut>): Bytes {
        buf.advance(this.offset)
        return when (val matchVal = this.string) {
            null -> take(buf, this.len)
            else -> {
                val string = matchVal
                buf.advance(this.len)
                string
            }
        }
    }

    public companion object
}

internal fun <B : Buf> decodeInt(buf: B, prefixSize: UByte): Result<Int, DecoderError> {
    // The octet limit is chosen such that the maximum allowed *value* can
    // never overflow an unsigned 32-bit integer. The maximum value of any
    // integer that can be encoded with 5 octets is ~2^28
    val MAX_BYTES: Int = 5
    val VARINT_MASK: UByte = 0x7Fu.toUByte()
    val VARINT_FLAG: UByte = 0x80u.toUByte()
    if (prefixSize < 1u.toUByte() || prefixSize > 8u.toUByte()) {
        return Result.Err<Int, DecoderError>(DecoderError.InvalidIntegerPrefix)
    }
    if (!buf.hasRemaining()) {
        return Result.Err<Int, DecoderError>(DecoderError.NeedMore(NeedMore.IntegerUnderflow))
    }
    val mask =
        if (prefixSize == 8u.toUByte()) {
            0xFF
        } else {
            (((1u.toUByte()).toUInt() shl (prefixSize.toInt())).toUByte()).wrappingSub(1u.toUByte())
        }
    var ret = (buf.getU8() and mask).toInt()
    if (ret < mask.toInt()) {
        // Value fits in the prefix bits
        return Result.Ok<Int, DecoderError>(ret)
    }
    // The int did not fit in the prefix bits, so continue reading.
    //
    // The total number of bytes used to represent the int. The first byte was
    // the prefix, so start at 1.
    var bytes = 1
    // The rest of the int is stored as a varint -- 7 bits for the value and 1
    // bit to indicate if it is the last byte.
    var shift = 0
    while (buf.hasRemaining()) {
        val b = buf.getU8()
        bytes += 1
        ret += ((b and VARINT_MASK).toInt()) shl shift.toInt()
        shift += 7
        if (b and VARINT_FLAG == 0u.toUByte()) {
            return Result.Ok<Int, DecoderError>(ret)
        }
        if (bytes == MAX_BYTES) {
            // The spec requires that this situation is an error
            return Result.Err<Int, DecoderError>(DecoderError.IntegerOverflow)
        }
    }
    return Result.Err<Int, DecoderError>(DecoderError.NeedMore(NeedMore.IntegerUnderflow))
}

internal fun <B : Buf> peekU8(buf: B): UByte? =
    if (buf.hasRemaining()) {
        buf.chunk()[0]
    } else {
        null
    }

internal fun take(buf: Cursor<BytesMut>, n: Int): Bytes {
    val pos = buf.position().toInt()
    val head = buf.getMut().splitTo(pos + n)
    buf.setPosition(0uL)
    head.advance(pos)
    return head.freeze()
}

internal fun consume(buf: Cursor<BytesMut>) {
    // remove bytes from the internal BytesMut when they have been successfully
    // decoded. This is a more permanent cursor position, which will be
    // used to resume if decoding was only partial.
    take(buf, 0)
}

public fun fromError(src: DecoderError): io.github.kotlinmania.h2.frame.Error = io.github.kotlinmania.h2.frame.Error.Hpack(src)

/**
 * Get an entry from the static table
 */
public fun getStatic(idx: Int): Header<HeaderName> =
    when (idx) {
        1 -> Header.Authority(BytesStr.fromStatic(""))
        2 -> Header.Method(Method.GET)
        3 -> Header.Method(Method.POST)
        4 -> Header.Path(BytesStr.fromStatic("/"))
        5 -> Header.Path(BytesStr.fromStatic("/index.html"))
        6 -> Header.Scheme(BytesStr.fromStatic("http"))
        7 -> Header.Scheme(BytesStr.fromStatic("https"))
        8 -> Header.Status(StatusCode.OK)
        9 -> Header.Status(StatusCode.NO_CONTENT)
        10 -> Header.Status(StatusCode.PARTIAL_CONTENT)
        11 -> Header.Status(StatusCode.NOT_MODIFIED)
        12 -> Header.Status(StatusCode.BAD_REQUEST)
        13 -> Header.Status(StatusCode.NOT_FOUND)
        14 -> Header.Status(StatusCode.INTERNAL_SERVER_ERROR)
        15 -> Header.Field(name = ACCEPT_CHARSET, value = HeaderValue.fromStatic(""))
        16 -> Header.Field(name = ACCEPT_ENCODING, value = HeaderValue.fromStatic("gzip, deflate"))
        17 -> Header.Field(name = ACCEPT_LANGUAGE, value = HeaderValue.fromStatic(""))
        18 -> Header.Field(name = ACCEPT_RANGES, value = HeaderValue.fromStatic(""))
        19 -> Header.Field(name = ACCEPT, value = HeaderValue.fromStatic(""))
        20 -> Header.Field(name = ACCESS_CONTROL_ALLOW_ORIGIN, value = HeaderValue.fromStatic(""))
        21 -> Header.Field(name = AGE, value = HeaderValue.fromStatic(""))
        22 -> Header.Field(name = ALLOW, value = HeaderValue.fromStatic(""))
        23 -> Header.Field(name = AUTHORIZATION, value = HeaderValue.fromStatic(""))
        24 -> Header.Field(name = CACHE_CONTROL, value = HeaderValue.fromStatic(""))
        25 -> Header.Field(name = CONTENT_DISPOSITION, value = HeaderValue.fromStatic(""))
        26 -> Header.Field(name = CONTENT_ENCODING, value = HeaderValue.fromStatic(""))
        27 -> Header.Field(name = CONTENT_LANGUAGE, value = HeaderValue.fromStatic(""))
        28 -> Header.Field(name = io.github.kotlinmania.http.header.ContentLength, value = HeaderValue.fromStatic(""))
        29 -> Header.Field(name = CONTENT_LOCATION, value = HeaderValue.fromStatic(""))
        30 -> Header.Field(name = CONTENT_RANGE, value = HeaderValue.fromStatic(""))
        31 -> Header.Field(name = CONTENT_TYPE, value = HeaderValue.fromStatic(""))
        32 -> Header.Field(name = COOKIE, value = HeaderValue.fromStatic(""))
        33 -> Header.Field(name = DATE, value = HeaderValue.fromStatic(""))
        34 -> Header.Field(name = ETAG, value = HeaderValue.fromStatic(""))
        35 -> Header.Field(name = EXPECT, value = HeaderValue.fromStatic(""))
        36 -> Header.Field(name = EXPIRES, value = HeaderValue.fromStatic(""))
        37 -> Header.Field(name = FROM, value = HeaderValue.fromStatic(""))
        38 -> Header.Field(name = HOST, value = HeaderValue.fromStatic(""))
        39 -> Header.Field(name = IF_MATCH, value = HeaderValue.fromStatic(""))
        40 -> Header.Field(name = IF_MODIFIED_SINCE, value = HeaderValue.fromStatic(""))
        41 -> Header.Field(name = IF_NONE_MATCH, value = HeaderValue.fromStatic(""))
        42 -> Header.Field(name = IF_RANGE, value = HeaderValue.fromStatic(""))
        43 -> Header.Field(name = IF_UNMODIFIED_SINCE, value = HeaderValue.fromStatic(""))
        44 -> Header.Field(name = LAST_MODIFIED, value = HeaderValue.fromStatic(""))
        45 -> Header.Field(name = LINK, value = HeaderValue.fromStatic(""))
        46 -> Header.Field(name = LOCATION, value = HeaderValue.fromStatic(""))
        47 -> Header.Field(name = MAX_FORWARDS, value = HeaderValue.fromStatic(""))
        48 -> Header.Field(name = PROXY_AUTHENTICATE, value = HeaderValue.fromStatic(""))
        49 -> Header.Field(name = PROXY_AUTHORIZATION, value = HeaderValue.fromStatic(""))
        50 -> Header.Field(name = RANGE, value = HeaderValue.fromStatic(""))
        51 -> Header.Field(name = REFERER, value = HeaderValue.fromStatic(""))
        52 -> Header.Field(name = REFRESH, value = HeaderValue.fromStatic(""))
        53 -> Header.Field(name = RETRY_AFTER, value = HeaderValue.fromStatic(""))
        54 -> Header.Field(name = SERVER, value = HeaderValue.fromStatic(""))
        55 -> Header.Field(name = SET_COOKIE, value = HeaderValue.fromStatic(""))
        56 -> Header.Field(name = STRICT_TRANSPORT_SECURITY, value = HeaderValue.fromStatic(""))
        57 -> Header.Field(name = TRANSFER_ENCODING, value = HeaderValue.fromStatic(""))
        58 -> Header.Field(name = USER_AGENT, value = HeaderValue.fromStatic(""))
        59 -> Header.Field(name = VARY, value = HeaderValue.fromStatic(""))
        60 -> Header.Field(name = VIA, value = HeaderValue.fromStatic(""))
        61 -> Header.Field(name = WWW_AUTHENTICATE, value = HeaderValue.fromStatic(""))
        else -> error("unreachable")
    }
