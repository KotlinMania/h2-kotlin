@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2.frame

// A helper macro that unpacks a sequence of 4 bytes found in the buffer with
// the given identifier, starting at the given offset, into the given integer
// type. Obviously, the integer type should be able to support at least 4
// bytes.
//
// # Examples
//
// ```ignore
// # // We ignore this doctest because the macro is not exported.
// let buf: [u8; 4] = [0, 0, 0, 1];
// assertEq(1u32, unpackOctets4(buf, 0, u32));
// ```

public class FrameInlineTests {
    @kotlin.test.Test
    public fun testUnpackOctets4() {
        val buf: UByteArray = ubyteArrayOf(0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 1u.toUByte())
        check(1u == ((buf[0 + 0].toUInt()) shl 24) or ((buf[0 + 1].toUInt()) shl 16) or ((buf[0 + 2].toUInt()) shl 8) or ((buf[0 + 3].toUInt()) shl 0))
    }
}
