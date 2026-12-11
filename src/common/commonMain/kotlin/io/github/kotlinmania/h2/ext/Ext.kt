// port-lint: source ext.rs
package io.github.kotlinmania.h2.ext

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.h2.frame.Error
import io.github.kotlinmania.h2.hpack.header.BytesStr
import io.github.kotlinmania.rustlang.core.convert.AsRef
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.str.error.Utf8Error

// Extensions specific to the HTTP/2 protocol.

/**
 * Represents the `: protocol` pseudo-header used by
 * the [Extended CONNECT Protocol].
 *
 * [Extended CONNECT Protocol]: https://datatracker.ietf.org/doc/html/rfc8441#section-4
 */
public open class Protocol(
    public var value: BytesStr,
) : AsRef<List<UByte>> {
    public open fun clone(): Protocol = Protocol(value)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Protocol) return false
        if (this.value != other.value) return false
        return true
    }

    override fun hashCode(): Int = this.value.hashCode()

    /**
     * Returns a str representation of the header.
     */
    public open fun asStr(): String = this.value.asStr()

    public override fun asRef(): List<UByte> = this.value.asRef()

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = this.value.fmt(f)

    public companion object {
        /**
         * Converts a static string to a protocol name.
         */
        public fun fromStatic(value: String): Protocol = Protocol(value = BytesStr.fromStatic(value))

        public fun tryFrom(bytes: Bytes): Result<Protocol, Utf8Error> {
            return Result.Ok<Protocol, Utf8Error>(Protocol(value = when (val tryResult = BytesStr.tryFrom(bytes)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Protocol, Utf8Error>(tryResult.errValue()) }))
        }

        public fun from(value: String): Protocol = Protocol(value = BytesStr.from(value))
    }
}
