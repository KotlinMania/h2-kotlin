// port-lint: tests hpack/test/fixture.rs
package io.github.kotlinmania.h2.hpack.test.fixture

import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.h2.hpack.decoder.Decoder
import io.github.kotlinmania.h2.hpack.encoder.Encoder
import io.github.kotlinmania.h2.hpack.header.Header
import io.github.kotlinmania.h2.hpack.header.new
import io.github.kotlinmania.h2.hpack.header.reify
import io.github.kotlinmania.hex.FromHex
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.io.cursor.Cursor
import io.github.kotlinmania.rustlang.core.ops.controlflow.ControlFlow
import io.github.kotlinmania.rustlang.core.slice.asArray
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.std.fs.File
import io.github.kotlinmania.rustlang.std.path.Path
import io.github.kotlinmania.serdejson.de.fromStr
import io.github.kotlinmania.serdejson.map.Value

internal fun testFixture(path: Path) {
    val file = File.open(path).unwrap()
    val data = RustAllocString.new()
    file.readToString(data).unwrap()
    val story: Value = fromStr(data.asStr()).unwrap()
    testStory(story)
}

internal fun testStory(story: Value) {
    val story1 = story.asObject().unwrap()
    when (val matchVal = story1.get("cases")) {
        null -> {}
        else -> {
            val cases = matchVal
            var cases1 =
                (cases
                    .asArray())!!
                    .iter().map({ case ->
                    val case1 = case.asObject().unwrap()
                    val size = case1.get("header_table_size")?.let({ v -> v.asU64().unwrap().toInt() })
                    val wire =
                        (case1
                            .get("wire"))!!
                            .asStr()
                            .unwrap()
                    val wire1: Vec<UByte, Global> = FromHex.fromHex(wire.encodeToByteArray().map { it.toUByte() }).unwrap()
                    val expect =
                        ((case1
                            .get("headers"))!!
                            .asArray())!!
                            .iter().map({ h ->
                            val h1 = h.asObject().unwrap()
                            val (name, value) = h1.iter().next()!!
                            Pair(name.clone(), value.asStr().unwrap().toString())
                        })
                            .collect()
                    Case(seqno = (case1
                        .get("seqno"))!!
                        .asU64()
                        .unwrap(), wire = wire1, expect = expect, headerTableSize = size)
                })
                    .collect()
            cases1.sortByKey({ c -> c.seqno })
            val decoder = Decoder.default()
            // First, check decoding against the fixtures
            for (case in cases1) {
                val expect = case.expect.clone()
                when (val matchVal1 = case.headerTableSize) {
                    null -> {}
                    else -> {
                        val size = matchVal1
                        decoder.queueSizeUpdate(size)
                    }
                }
                val buf = BytesMut.withCapacity(case.wire.len())
                buf.extendFromSlice(case.wire)
                decoder
                    .decode(Cursor.new(buf), { e ->
                        val (name, value) = expect.remove(0)
                        check(name == keyStr(e))
                        check(value == valueStr(e))
                        ControlFlow.Continue<Unit, Unit>(Unit)
                    })
                    .unwrap()
                check(0 == expect.len())
            }
            val encoder = Encoder.default()
            val decoder1 = Decoder.default()
            // Now, encode the headers
            for (case1 in cases1) {
                val limit = 64 * 1024
                val buf1 = BytesMut.withCapacity(limit)
                when (val matchVal2 = case1.headerTableSize) {
                    null -> {}
                    else -> {
                        val size1 = matchVal2
                        encoder.updateMaxSize(size1)
                        decoder1.queueSizeUpdate(size1)
                    }
                }
                var input =
                    ArrayDeque((ArrayDeque(case1.expect.asSlice())).map({ (name, value) ->
                        Header.new(name.clone().into(), value.clone().into()).unwrap().into()
                    }))
                        .collect()
                encoder.encode(input.clone(), buf1)
                decoder1
                    .decode(Cursor.new(buf1), { e ->
                        check(e == input.remove(0).reify().unwrap())
                        ControlFlow.Continue<Unit, Unit>(Unit)
                    })
                    .unwrap()
                check(0 == input.len())
            }
        }
    }
}

public open class Case internal constructor(
    public var seqno: ULong,
    wireCtorArg: Vec<UByte, Global>,
    expectCtorArg: Vec<Pair<RustAllocString, RustAllocString>, Global>,
    public var headerTableSize: Int?,
) {
    public var wire: Vec<UByte, Global> = wireCtorArg
        internal set

    public var expect: Vec<Pair<RustAllocString, RustAllocString>, Global> = expectCtorArg
        internal set

    public companion object {
        public operator fun invoke(
            seqno: ULong,
            wire: Vec<UByte, Global>,
            expect: Vec<Pair<RustAllocString, RustAllocString>, Global>,
            headerTableSize: Int?,
        ): Case = Case(
            seqno = seqno,
            wireCtorArg = wire,
            expectCtorArg = expect,
            headerTableSize = headerTableSize,
        )
    }
}

internal fun keyStr(e: Header<HeaderName>): String =
    when (e) {
        is Header.Field -> {
            val name = e.name
            name.asStr()
        }
        is Header.Authority -> ":authority"
        is Header.Method -> ":method"
        is Header.Scheme -> ":scheme"
        is Header.Path -> ":path"
        is Header.Protocol -> ":protocol"
        is Header.Status -> ":status"
    }

internal fun valueStr(e: Header<HeaderName>): String =
    when (e) {
        is Header.Field -> {
            val value = e.value
            value.toStr().unwrap()
        }
        is Header.Authority -> {
            val (v) = e
            v
        }
        is Header.Method -> {
            val (m) = e
            m.asStr()
        }
        is Header.Scheme -> {
            val (v1) = e
            v1
        }
        is Header.Path -> {
            val (v2) = e
            v2
        }
        is Header.Protocol -> {
            val (v3) = e
            v3.asStr()
        }
        is Header.Status -> {
            val (v4) = e
            v4.asStr()
        }
    }
