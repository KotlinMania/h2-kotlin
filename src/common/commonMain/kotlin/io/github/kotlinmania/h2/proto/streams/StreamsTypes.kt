package io.github.kotlinmania.h2.proto.streams

import io.github.kotlinmania.rustlang.core.fmt.builders.DebugStruct

public sealed class BufferStatus {
    public data object Complete : BufferStatus()
    public data object CodecFull : BufferStatus()

    public fun rustEquals(other: BufferStatus): Boolean = this == other

    private fun kmDiscriminant(): Int =
        when (this) {
            Complete -> 0
            CodecFull -> 1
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

public interface DebugStructExt {
    public fun h2FieldIf(name: String, value: Boolean): DebugStruct

    public fun <T> h2FieldIfThen(name: String, cond: Boolean, value: T): DebugStruct

    public fun <T> h2FieldSome(name: String, value: T?): DebugStruct
}
