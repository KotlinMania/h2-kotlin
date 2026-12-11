// port-lint: source hpack/encoder.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2.hpack.encoder

import io.github.kotlinmania.bytes.buf.bufmut.BufMut
import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.hpack.header.Header
import io.github.kotlinmania.h2.hpack.header.isSensitive
import io.github.kotlinmania.h2.hpack.header.name
import io.github.kotlinmania.h2.hpack.header.reify
import io.github.kotlinmania.h2.hpack.header.valueSlice
import io.github.kotlinmania.h2.hpack.huffman.encode.encode
import io.github.kotlinmania.h2.hpack.table.Index
import io.github.kotlinmania.h2.hpack.table.Table
import io.github.kotlinmania.http.header.name.HeaderName
import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.tracing.traceSpan

public val DEFAULT_MAX_ALLOWED_SIZE: Int = 4 * 1024

public open class Encoder(
    public var table: Table,
    public var maxAllowedSize: Int,
    public var sizeUpdate: SizeUpdate?,
    /**
     * Reusable buffer for the encoded header block of a single frame.
     *
     * A header block only has to live until it is copied into the
     * connection write buffer, so the buffer that holds it can be reused
     * across frames instead of being allocated and freed per frame. See
     * `takeScratch` / `returnScratch`.
     */
    public var scratch: BytesMut,
) {
    override fun toString(): String = "Encoder(table=$table, maxAllowedSize=$maxAllowedSize, sizeUpdate=$sizeUpdate, scratch=$scratch)"

    /**
     * Takes the reusable buffer for one header-block encode.
     *
     * The buffer is returned by `returnScratch` once the encoded block has
     * been copied into the write buffer. If it is not returned - the
     * CONTINUATION path keeps it, since the remainder is still needed - the
     * next call simply starts from a fresh buffer.
     */
    public open fun takeScratch(): BytesMut = (this.scratch).also { this.scratch = BytesMut.default() }

    /**
     * Returns a fully-written header block buffer for reuse.
     */
    public open fun returnScratch(scratch: BytesMut) {
        this.scratch = scratch
    }

    /**
     * Queues a max size update.
     *
     * The next call to `encode` will include a dynamic size update frame.
     */
    public open fun updateMaxSize(value: Int) {
        val value1 = minOf(value, this.maxAllowedSize)
        when (val matchVal = this.sizeUpdate) {
            is SizeUpdate.One -> {
                val (old) = matchVal
                if (value1 > old) {
                    if (old > this.table.maxSize()) {
                        this.sizeUpdate = SizeUpdate.One(value1)
                    } else {
                        this.sizeUpdate = SizeUpdate.Two(old, value1)
                    }
                } else {
                    this.sizeUpdate = SizeUpdate.One(value1)
                }
            }
            is SizeUpdate.Two -> {
                val (min, _) = matchVal
                if (value1 < min) {
                    this.sizeUpdate = SizeUpdate.One(value1)
                } else {
                    this.sizeUpdate = SizeUpdate.Two(min, value1)
                }
            }
            null -> {
                if (value1 != this.table.maxSize()) {
                    // Don't bother writing a frame if the value already matches
                    // the table's max size.
                    this.sizeUpdate = SizeUpdate.One(value1)
                }
            }
        }
    }

    /**
     * Encode a set of headers into the provide buffer
     */
    public open fun <I> encode(headers: I, dst: BytesMut) where I : Iterable<Header<HeaderName?>> {
        val span = traceSpan("hpack::encode")
        span.enter()
        this.encodeSizeUpdates(dst)
        var lastIndex = null
        for (header in headers) {
            run {
                val matchVal = header.reify()
                when (matchVal) { is Result.Ok<*, *> -> {
                    val header1 = matchVal.okValue()
                    val index = this.table.index(header1)
                    this.encodeHeader(index, dst)
                    lastIndex = index
                }; is Result.Err<*, *> -> {
                    val value = matchVal.errValue()
                    this.encodeHeaderWithoutName((lastIndex ?: error("encoding header without name, but no previous index to use for name")), value, dst)
                } }
            }
        }
    }

    public open fun encodeSizeUpdates(dst: BytesMut) {
        when (val matchVal = this.sizeUpdate.also { this.sizeUpdate = null }) {
            is SizeUpdate.One -> {
                val (value) = matchVal
                this.table.resize(value)
                encodeSizeUpdate(value, dst)
            }
            is SizeUpdate.Two -> {
                val (min, max) = matchVal
                this.table.resize(min)
                this.table.resize(max)
                encodeSizeUpdate(min, dst)
                encodeSizeUpdate(max, dst)
            }
            null -> {}
        }
    }

    public open fun encodeHeader(index: Index, dst: BytesMut) {
        when (index) {
            is Index.Indexed -> {
                val (idx, _) = index
                encodeInt(idx, 7, 0x80u.toUByte(), dst)
            }
            is Index.Name -> {
                val (idx1, _) = index
                val header = this.table.resolve(index)
                encodeNotIndexed(idx1, header.valueSlice(), header.isSensitive(), dst)
            }
            is Index.Inserted -> {
                val header1 = this.table.resolve(index)
                check(!header1.isSensitive())
                dst.putU8(0x40)
                encodeStr(header1.name().asSlice(), dst)
                encodeStr(header1.valueSlice(), dst)
            }
            is Index.InsertedValue -> {
                val (idx2, _) = index
                val header2 = this.table.resolve(index)
                check(!header2.isSensitive())
                encodeInt(idx2, 6, 0x40u.toUByte(), dst)
                encodeStr(header2.valueSlice(), dst)
            }
            is Index.NotIndexed -> {
                val header3 = this.table.resolve(index)
                encodeNotIndexed2(header3.name().asSlice(), header3.valueSlice(), header3.isSensitive(), dst)
            }
        }
    }

    public open fun encodeHeaderWithoutName(last: Index, value: HeaderValue, dst: BytesMut) {
        when (last) {
            is Index.Indexed -> {
                val idx = this.table.resolveIdx(last)
                encodeNotIndexed(idx, value.asRef(), value.isSensitive(), dst)
            }
            is Index.Name -> {
                val idx1 = this.table.resolveIdx(last)
                encodeNotIndexed(idx1, value.asRef(), value.isSensitive(), dst)
            }
            is Index.Inserted -> {
                val idx2 = this.table.resolveIdx(last)
                encodeNotIndexed(idx2, value.asRef(), value.isSensitive(), dst)
            }
            is Index.InsertedValue -> {
                val idx3 = this.table.resolveIdx(last)
                encodeNotIndexed(idx3, value.asRef(), value.isSensitive(), dst)
            }
            is Index.NotIndexed -> {
                val last1 = this.table.resolve(last)
                encodeNotIndexed2(last1.name().asSlice(), value.asRef(), value.isSensitive(), dst)
            }
        }
    }

    public companion object {
        public fun new(maxSize: Int, capacity: Int): Encoder {
            val maxSize1 = minOf(maxSize, DEFAULT_MAX_ALLOWED_SIZE)
            return Encoder(table = Table.new(maxSize1, capacity), maxAllowedSize = DEFAULT_MAX_ALLOWED_SIZE, sizeUpdate = null, scratch = BytesMut.new())
        }

        public fun default(): Encoder = Encoder.new(4096, 0)
    }
}

public sealed class SizeUpdate {
    public data class One(
        public var value: Int,
    ) : SizeUpdate()
    public data class Two(
        public var field0: Int,
        public var field1: Int,
    ) : SizeUpdate()

    public fun rustEquals(other: SizeUpdate): Boolean = this == other
}

internal fun encodeSizeUpdate(value: Int, dst: BytesMut) {
    encodeInt(value, 5, 0x20u.toUByte(), dst)
}

internal fun encodeNotIndexed(name: Int, value: List<UByte>, sensitive: Boolean, dst: BytesMut) {
    if (sensitive) {
        encodeInt(name, 4, 0x10u.toUByte(), dst)
    } else {
        encodeInt(name, 4, 0u.toUByte(), dst)
    }
    encodeStr(value, dst)
}

internal fun encodeNotIndexed2(name: List<UByte>, value: List<UByte>, sensitive: Boolean, dst: BytesMut) {
    if (sensitive) {
        dst.putU8(0x10)
    } else {
        dst.putU8(0)
    }
    encodeStr(name, dst)
    encodeStr(value, dst)
}

internal fun encodeStr(value: List<UByte>, dst: BytesMut) {
    if (!value.isEmpty()) {
        val idx = position(dst)
        // Push a Note byte for the length header
        dst.putU8(0)
        // Encode with huffman
        encode(value, dst)
        val huffLen = position(dst) - (idx + 1)
        if (encodeIntOneByte(huffLen, 7)) {
            // Write the string head
            dst[idx] = 0x80u.toUByte() or huffLen.toUByte()
        } else {
            // Write the head to a Note
            val PLACEHOLDER_LEN: Int = 8
            val buf = UByteArray(PLACEHOLDER_LEN) { 0u.toUByte() }
            val headLen = run {
                val headDst = buf
                encodeInt(huffLen, 7, 0x80u.toUByte(), headDst)
                PLACEHOLDER_LEN - headDst.remainingMut()
            }
            // This is just done to reserve space in the destination
            dst.putSlice(((buf).sliceArray(1 until headLen)).asList())
            // Shift the header forward
            for (i in 0 until huffLen) {
                val srcI = idx + 1 + (huffLen - (i + 1))
                val dstI = idx + headLen + (huffLen - (i + 1))
                dst[dstI] = dst[srcI]
            }
            // Copy in the head
            for (i1 in 0 until headLen) {
                dst[idx + i1] = buf[i1]
            }
        }
    } else {
        // Write an empty string
        dst.putU8(0)
    }
}

/**
 * Encode an integer into the given destination buffer
 */
internal fun <B : BufMut> encodeInt(value: Int, prefixBits: Int, firstByte: UByte, dst: B) {
    var value1 = value
    if (encodeIntOneByte(value1, prefixBits)) {
        dst.putU8(firstByte or value1.toUByte())
        return
    }
    val low = (1 shl prefixBits) - 1
    value1 -= low
    dst.putU8(firstByte or low.toUByte())
    while (value1 >= 128) {
        dst.putU8(0x80u.toUByte() or value1.toUByte())
        value1 = value1 shr 7
    }
    dst.putU8(value1.toUByte())
}

/**
 * Returns true if the in the int can be fully encoded in the first byte.
 */
internal fun encodeIntOneByte(value: Int, prefixBits: Int): Boolean = value < (1 shl prefixBits) - 1

internal fun position(buf: BytesMut): Int = buf.len()
