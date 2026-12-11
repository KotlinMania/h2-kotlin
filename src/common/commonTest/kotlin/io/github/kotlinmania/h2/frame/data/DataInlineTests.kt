// port-lint: tests frame/data.rs
package io.github.kotlinmania.h2.frame.data

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.rustlang.core.slice.copyFromSlice
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

internal fun dataFrame(data: List<UByte>, padLen: UByte?): Data<Bytes> = Data(streamId = StreamId.from(1u), data = Bytes.copyFromSlice(data), flags = DataFlags.default(), padLen = padLen)

public class DataInlineTests {
    @kotlin.test.Test
    public fun paddingOverheadNoPadding() {
        val frame = dataFrame("hello".encodeToByteArray().map { it.toUByte() }, null)
        check(frame.flowControlledLen() - frame.payload().len() == 0)
    }

    @kotlin.test.Test
    public fun paddingOverheadSmall() {
        val frame = dataFrame("hello".encodeToByteArray().map { it.toUByte() }, 10)
        check(frame.flowControlledLen() - frame.payload().len() == 11)
    }

    @kotlin.test.Test
    public fun paddingOverheadMaxDoesNotOverflow() {
        // Regression: the old paddedLen() returned u8, so padLen=255
        // caused 255u8 + 1 = 0. The correct overhead is 256.
        val frame = dataFrame("".encodeToByteArray().map { it.toUByte() }, 255)
        check(frame.flowControlledLen() - frame.payload().len() == 256)
    }

    @kotlin.test.Test
    public fun paddingOverheadMaxWithData() {
        val frame = dataFrame("hello".encodeToByteArray().map { it.toUByte() }, 255)
        check(frame.flowControlledLen() - frame.payload().len() == 256)
        check(frame.flowControlledLen() == 261)
    }
}
