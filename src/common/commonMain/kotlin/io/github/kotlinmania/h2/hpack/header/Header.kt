// port-lint: source hpack/header.rs
package io.github.kotlinmania.h2.hpack.header

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.h2.ext.Protocol
import io.github.kotlinmania.h2.frame.Error
import io.github.kotlinmania.h2.hpack.decoder.DecoderError
import io.github.kotlinmania.h2.hpack.decoder.NeedMore
import io.github.kotlinmania.http.header.name.AGE
import io.github.kotlinmania.http.header.name.AUTHORIZATION
import io.github.kotlinmania.http.header.name.COOKIE
import io.github.kotlinmania.http.header.name.ETAG
import io.github.kotlinmania.http.header.name.HeaderName
import io.github.kotlinmania.http.header.name.IF_MODIFIED_SINCE
import io.github.kotlinmania.http.header.name.IF_NONE_MATCH
import io.github.kotlinmania.http.header.name.LOCATION
import io.github.kotlinmania.http.header.name.SET_COOKIE
import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.status.StatusCode
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.convert.AsRef
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.copyFromSlice
import io.github.kotlinmania.rustlang.core.str.error.Utf8Error
import io.github.kotlinmania.rustlang.core.str.fromUtf8
import io.github.kotlinmania.rustlang.core.str.fromUtf8Unchecked

/**
 * HTTP/2 Header
 */
public sealed class Header<T> {
    public data class Field<T>(
        public var name: T,
        public var value: HeaderValue,
    ) : Header<T>()

    // Note: Change these types to `http.uri` types.
    public data class Authority<T>(
        public var value: BytesStr,
    ) : Header<T>()
    public data class Method<T>(
        public var value: io.github.kotlinmania.http.method.Method,
    ) : Header<T>()
    public data class Scheme<T>(
        public var value: BytesStr,
    ) : Header<T>()
    public data class Path<T>(
        public var value: BytesStr,
    ) : Header<T>()
    public data class Protocol<T>(
        public var value: io.github.kotlinmania.h2.ext.Protocol,
    ) : Header<T>()
    public data class Status<T>(
        public var value: StatusCode,
    ) : Header<T>()

    public fun rustEquals(other: Header<T>): Boolean = this == other

    public companion object
}

/**
 * The header field name
 */
public sealed class Name {
    public data class Field(
        public var value: HeaderName,
    ) : Name()
    public data object Authority : Name()
    public data object Method : Name()
    public data object Scheme : Name()
    public data object Path : Name()
    public data object Protocol : Name()
    public data object Status : Name()

    public fun rustEquals(other: Name): Boolean = this == other

    public open fun intoEntry(value: Bytes): Result<Header<HeaderName>, DecoderError> {
        return when (this) {
            is Name.Field -> {
                val (name) = this
                Result.Ok<Header<HeaderName>, DecoderError>(Header.Field(name = name.clone(), value = when (val tryResult = HeaderValue.fromBytes(value)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }))
            }
            Name.Authority -> Result.Ok<Header<HeaderName>, DecoderError>(Header.Authority(when (val tryResult = BytesStr.tryFrom(value)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }))
            Name.Method -> Result.Ok<Header<HeaderName>, DecoderError>(Header.Method(when (val tryResult = Method.fromBytes(value)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }))
            Name.Scheme -> Result.Ok<Header<HeaderName>, DecoderError>(Header.Scheme(when (val tryResult = BytesStr.tryFrom(value)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }))
            Name.Path -> Result.Ok<Header<HeaderName>, DecoderError>(Header.Path(when (val tryResult = BytesStr.tryFrom(value)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }))
            Name.Protocol -> Result.Ok<Header<HeaderName>, DecoderError>(Header.Protocol(when (val tryResult = io.github.kotlinmania.h2.ext.Protocol.tryFrom(value)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }))
            Name.Status -> {
                run {
                    val matchVal = StatusCode.fromBytes(value)
                    when (matchVal) { is Result.Ok<*, *> -> {
                        val status = matchVal.okValue()
                        Result.Ok<Header<HeaderName>, DecoderError>(Header.Status(status))
                    }; is Result.Err<*, *> -> {
                        Result.Err<Header<HeaderName>, DecoderError>(DecoderError.InvalidStatusCode)
                    } }
                }
            }
        }
    }

    public open fun asSlice(): List<UByte> =
        when (this) {
            is Name.Field -> {
                val (name) = this
                name.asRef()
            }
            Name.Authority -> ":authority".encodeToByteArray().map { it.toUByte() }
            Name.Method -> ":method".encodeToByteArray().map { it.toUByte() }
            Name.Scheme -> ":scheme".encodeToByteArray().map { it.toUByte() }
            Name.Path -> ":path".encodeToByteArray().map { it.toUByte() }
            Name.Protocol -> ":protocol".encodeToByteArray().map { it.toUByte() }
            Name.Status -> ":status".encodeToByteArray().map { it.toUByte() }
        }
}

public open class BytesStr(
    public var value: Bytes,
) : AsRef<List<UByte>> {
    public var field0: Bytes
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): BytesStr = BytesStr(value)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is BytesStr) return false
        if (this.value != other.value) return false
        return true
    }

    override fun hashCode(): Int = this.value.hashCode()

    // ===== impl BytesStr =====
    public open fun asStr(): String {
        // Safety: check valid utf-8 in constructor
        return fromUtf8Unchecked(this.value.asRef())
    }

    public open fun intoInner(): Bytes = this.value

    public open fun deref(): String = this.asStr()

    public override fun asRef(): List<UByte> = this.value.asRef()

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> = this.value.fmt(f)

    public companion object {
        public fun default(): BytesStr = BytesStr(null as Bytes)

        public fun fromStatic(value: String): BytesStr = BytesStr(Bytes.fromStatic(value.encodeToByteArray().map { it.toUByte() }))

        public fun from(value: String): BytesStr = BytesStr(Bytes.copyFromSlice(value.encodeToByteArray().map { it.toUByte() }))

        public fun tryFrom(bytes: Bytes): Result<BytesStr, Utf8Error> {
            when (val tryResult = fromUtf8(bytes.asRef())) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<BytesStr, Utf8Error>(tryResult.errValue())
            }
            return Result.Ok<BytesStr, Utf8Error>(BytesStr(bytes))
        }
    }
}

public fun len(name: HeaderName, value: HeaderValue): Int {
    val n: String = name.asRef()
    return 32 + n.length + value.len()
}

public fun Header<HeaderName?>.reify(): Result<Header<HeaderName>, HeaderValue> {
    return Result.Ok<Header<HeaderName>, HeaderValue>(when {
        this is Header.Field && (this as Header.Field<HeaderName?>).name != null -> {
            val n = this.name!!
            val value = this.value
            Header.Field(name = n, value = value)
        }
        this is Header.Field && (this as Header.Field<HeaderName?>).name == null -> {
            val value1 = this.value
            return Result.Err<Header<HeaderName>, HeaderValue>(value1)
        }
        this is Header.Authority -> {
            val (v) = this
            Header.Authority(v)
        }
        this is Header.Method -> {
            val (v1) = this
            Header.Method(v1)
        }
        this is Header.Scheme -> {
            val (v2) = this
            Header.Scheme(v2)
        }
        this is Header.Path -> {
            val (v3) = this
            Header.Path(v3)
        }
        this is Header.Protocol -> {
            val (v4) = this
            Header.Protocol(v4)
        }
        this is Header.Status -> {
            val (v5) = this
            Header.Status(v5)
        }
        else -> error("unreachable")
    })
}

public fun Header.Companion.new(name: Bytes, value: Bytes): Result<Header<HeaderName>, DecoderError> {
    if (name.isEmpty()) {
        return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.NeedMore(NeedMore.UnexpectedEndOfStream))
    }
    return if (name[0] == 58u.toUByte()) {
        when (name[1 until name.size]) {
            "authority".encodeToByteArray() -> {
                val value1 = when (val tryResult = BytesStr.tryFrom(value)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }
                Result.Ok<Field, DecoderError>(Header.Authority(value1))
            }
            "method".encodeToByteArray() -> {
                val method = when (val tryResult = Method.fromBytes(value)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }
                Result.Ok<Field, DecoderError>(Header.Method(method))
            }
            "scheme".encodeToByteArray() -> {
                val value2 = when (val tryResult = BytesStr.tryFrom(value)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }
                Result.Ok<Field, DecoderError>(Header.Scheme(value2))
            }
            "path".encodeToByteArray() -> {
                val value3 = when (val tryResult = BytesStr.tryFrom(value)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }
                Result.Ok<Field, DecoderError>(Header.Path(value3))
            }
            "protocol".encodeToByteArray() -> {
                val value4 = when (val tryResult = Protocol.tryFrom(value)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }
                Result.Ok<Field, DecoderError>(Header.Protocol(value4))
            }
            "status".encodeToByteArray() -> {
                val status = when (val tryResult = StatusCode.fromBytes(value)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }
                Result.Ok<Field, DecoderError>(Header.Status(status))
            }
            else -> Result.Err<Field, DecoderError>(DecoderError.InvalidPseudoheader)
        }
    } else {
        // HTTP/2 requires lower case header names
        val name1 = when (val tryResult = HeaderName.fromLowercase(name)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }
        val value5 = when (val tryResult = HeaderValue.fromBytes(value)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Header<HeaderName>, DecoderError>(DecoderError.from(tryResult.errValue())) }
        Result.Ok<Field, DecoderError>(Header.Field(name = name1, value = value5))
    }
}

public fun Header<HeaderName>.len(): Int =
    when (this) {
        is Header.Field -> {
            val name = this.name
            val value = this.value
            io.github.kotlinmania.h2.hpack.header.len(name, value)
        }
        is Header.Authority -> {
            val (v) = this
            32 + 10 + v.deref().len()
        }
        is Header.Method -> {
            val (v1) = this
            32 + 7 + v1.asRef().len()
        }
        is Header.Scheme -> {
            val (v2) = this
            32 + 7 + v2.deref().len()
        }
        is Header.Path -> {
            val (v3) = this
            32 + 5 + v3.deref().len()
        }
        is Header.Protocol -> {
            val (v4) = this
            32 + 9 + v4.asStr().length
        }
        is Header.Status -> 32 + 7 + 3
    }

/**
 * Returns the header name
 */
public fun Header<HeaderName>.name(): Name =
    when (this) {
        is Header.Field -> {
            val name = this.name
            Name.Field(name)
        }
        is Header.Authority -> Name.Authority
        is Header.Method -> Name.Method
        is Header.Scheme -> Name.Scheme
        is Header.Path -> Name.Path
        is Header.Protocol -> Name.Protocol
        is Header.Status -> Name.Status
    }

public fun Header<HeaderName>.valueSlice(): List<UByte> =
    when (this) {
        is Header.Field -> {
            val value = this.value
            value.asRef()
        }
        is Header.Authority -> {
            val (v) = this
            v.asRef()
        }
        is Header.Method -> {
            val (v1) = this
            v1.asRef().asRef()
        }
        is Header.Scheme -> {
            val (v2) = this
            v2.asRef()
        }
        is Header.Path -> {
            val (v3) = this
            v3.asRef()
        }
        is Header.Protocol -> {
            val (v4) = this
            v4.asRef()
        }
        is Header.Status -> {
            val (v5) = this
            v5.asStr()
        }
    }

public fun Header<HeaderName>.valueEq(other: Header<HeaderName>): Boolean =
    when (this) {
        is Header.Field -> {
            val value = this.value
            val a = value
            when (other) {
                is Header.Field -> {
                    val value1 = other.value
                    a == value1
                }
                else -> false
            }
        }
        is Header.Authority -> {
            val (a1) = this
            when (other) {
                is Header.Authority -> {
                    val (b) = other
                    a1 == b
                }
                else -> false
            }
        }
        is Header.Method -> {
            val (a2) = this
            when (other) {
                is Header.Method -> {
                    val (b1) = other
                    a2 == b1
                }
                else -> false
            }
        }
        is Header.Scheme -> {
            val (a3) = this
            when (other) {
                is Header.Scheme -> {
                    val (b2) = other
                    a3 == b2
                }
                else -> false
            }
        }
        is Header.Path -> {
            val (a4) = this
            when (other) {
                is Header.Path -> {
                    val (b3) = other
                    a4 == b3
                }
                else -> false
            }
        }
        is Header.Protocol -> {
            val (a5) = this
            when (other) {
                is Header.Protocol -> {
                    val (b4) = other
                    a5 == b4
                }
                else -> false
            }
        }
        is Header.Status -> {
            val (a6) = this
            when (other) {
                is Header.Status -> {
                    val (b5) = other
                    a6 == b5
                }
                else -> false
            }
        }
    }

public fun Header<HeaderName>.isSensitive(): Boolean =
    when (this) {
        is Header.Field -> {
            val value = this.value
            value.isSensitive()
        }
        // Note: Technically these other header values can be sensitive too.
        else -> false
    }

public fun Header<HeaderName>.skipValueIndex(): Boolean =
    when (this) {
        is Header.Field -> {
            val name = this.name
            when (name) {
                AGE, AUTHORIZATION, io.github.kotlinmania.http.header.ContentLength, ETAG, IF_MODIFIED_SINCE, IF_NONE_MATCH, LOCATION, COOKIE, SET_COOKIE -> true
                else -> false
            }
        }
        is Header.Path -> true
        else -> false
    }

// Mostly for tests
public fun fromHeaderOptionHeaderName(src: Header<HeaderName>): Header<HeaderName?> =
    when (src) {
        is Header.Field -> {
            val name = src.name
            val value = src.value
            Header.Field(name = name, value = value)
        }
        is Header.Authority -> {
            val (v) = src
            Header.Authority(v)
        }
        is Header.Method -> {
            val (v1) = src
            Header.Method(v1)
        }
        is Header.Scheme -> {
            val (v2) = src
            Header.Scheme(v2)
        }
        is Header.Path -> {
            val (v3) = src
            Header.Path(v3)
        }
        is Header.Protocol -> {
            val (v4) = src
            Header.Protocol(v4)
        }
        is Header.Status -> {
            val (v5) = src
            Header.Status(v5)
        }
    }
