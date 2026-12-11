// port-lint: source hpack/table.rs
package io.github.kotlinmania.h2.hpack.table

import io.github.kotlinmania.fnv.FnvHasher
import io.github.kotlinmania.h2.hpack.header.Header
import io.github.kotlinmania.h2.hpack.header.isSensitive
import io.github.kotlinmania.h2.hpack.header.len
import io.github.kotlinmania.h2.hpack.header.name
import io.github.kotlinmania.h2.hpack.header.skipValueIndex
import io.github.kotlinmania.h2.hpack.header.valueEq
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
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.collections.vecdeque.VecDeque
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.convert.num.from
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.mem.replace
import io.github.kotlinmania.rustlang.core.num.nextPowerOfTwo
import io.github.kotlinmania.rustlang.core.num.wrappingAdd
import io.github.kotlinmania.rustlang.core.num.wrappingSub
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

/**
 * HPACK encoder table
 */
public open class Table internal constructor(
    public var mask: Int,
    indicesCtorArg: Vec<Pos?, Global>,
    slotsCtorArg: VecDeque<Slot, io.github.kotlinmania.rustlang.alloc.alloc.Global>,
    public var inserted: Int,
    // Size is in bytes
    public var size: Int,
    internal var maxSize: Int,
) {
    public var indices: Vec<Pos?, Global> = indicesCtorArg
        internal set

    public var slots: VecDeque<Slot, io.github.kotlinmania.rustlang.alloc.alloc.Global> = slotsCtorArg
        internal set

    override fun toString(): String = "Table(mask=$mask, indices=$indices, slots=$slots, inserted=$inserted, size=$size, maxSize=$maxSize)"

    public open fun capacity(): Int = usableCapacity(this.indices.len())

    public open fun maxSize(): Int = this.maxSize

    /**
     * Gets the header stored in the table
     */
    public open fun resolve(index: Index): Header<HeaderName> =
        when (index) {
            is Index.Indexed -> {
                val (_, h) = index
                h
            }
            is Index.Name -> {
                val (_, h1) = index
                h1
            }
            is Index.Inserted -> {
                val (idx) = index
                this.slots[idx].header
            }
            is Index.InsertedValue -> {
                val (_, idx1) = index
                this.slots[idx1].header
            }
            is Index.NotIndexed -> {
                val (h2) = index
                h2
            }
        }

    public open fun resolveIdx(index: Index): Int =
        when (index) {
            is Index.Indexed -> {
                val (idx, _) = index
                idx
            }
            is Index.Name -> {
                val (idx1, _) = index
                idx1
            }
            is Index.Inserted -> {
                val (idx2) = index
                idx2 + DYN_OFFSET
            }
            is Index.InsertedValue -> {
                val (_, slotIdx) = index
                slotIdx + DYN_OFFSET
            }
            is Index.NotIndexed -> error("cannot resolve index")
        }

    /**
     * Index the header in the HPACK table.
     */
    public open fun index(header: Header<HeaderName>): Index {
        // Check the static table
        val statik = indexStatic(header)
        // Don't index certain headers. This logic is borrowed from nghttp2.
        if (header.skipValueIndex()) {
            // Right now, if this is true, the header name is always in the
            // static table. At some point in the future, this might not be true
            // and this logic will need to be updated.
            check(statik != null) { "skip_value_index requires a static name" }
            return Index.new(statik, header)
        }
        // If the header is already indexed by the static table, return that
        if (statik.second == true) {
            val n = statik.first
            return Index.Indexed(n, header)
        }
        // Don't index large headers
        if (header.len() * 4 > this.maxSize * 3) {
            return Index.new(statik, header)
        }
        return this.indexDynamic(header, statik)
    }

    public open fun indexDynamic(header: Header<HeaderName>, statik: Pair<Int, Boolean>?): Index {
        check(this.assertValidState("one"))
        if (header.len() + this.size < this.maxSize || !header.isSensitive()) {
            // Only grow internal storage if needed
            this.reserveOne()
        }
        if (this.indices.isEmpty()) {
            // If `indices` is not empty, then it is impossible for all
            // `indices` entries to be `Some`. So, we only need to check for the
            // empty case.
            return Index.new(statik, header)
        }
        val hash = hashHeader(header)
        val desiredPos = desiredPos(this.mask, hash)
        var probe = desiredPos
        var dist = 0
        check(this.indices.len() > 0)
        while (true) {
            if (probe < this.indices.len()) {
                run {
                    when (val matchVal = this.indices.get(probe)) {
                        null -> {
                            return this.indexVacant(header, hash, dist, probe, statik)
                        }
                        else -> {
                            val pos = matchVal
                            // The slot is already occupied, but check if it has a lower
                            // displacement.
                            val theirDist = probeDistance(this.mask, pos.hash, probe)
                            val slotIdx = pos.index.wrappingAdd(this.inserted)
                            if (theirDist < dist) {
                                // Index robinhood
                                return this.indexVacant(header, hash, dist, probe, statik)
                            } else if (pos.hash == hash && this.slots[slotIdx].header.name() == header.name()) {
                                // Matching name, check values
                                return this.indexOccupied(header, hash, pos.index, statik?.let({ (n, _) -> n }))
                            }
                        }
                    }
                    dist += 1
                }
                probe += 1
            } else {
                probe = 0
            }
        }
    }

    public open fun indexOccupied(header: Header<HeaderName>, hash: HashValue, index: Int, statik: Int?): Index {
        var index1 = index
        check(this.assertValidState("top"))
        // There already is a match for the given header name. Check if a value
        // matches. The header will also only be inserted if the table is not at
        // capacity.
        while (true) {
            // Compute the real index into the VecDeque
            val realIdx = index1.wrappingAdd(this.inserted)
            if (this.slots[realIdx].header.valueEq(header)) {
                // We have a full match!
                return Index.dynamicMatch(realIdx + DYN_OFFSET, header)
            }
            when (val matchVal = this.slots[realIdx].next) {
                null -> {}
                else -> {
                    val next = matchVal
                    index1 = next
                    continue
                }
            }
            if (header.isSensitive()) {
                // Should we assert this?
                // debugAssert(statik.isNone());
                return Index.Name(realIdx + DYN_OFFSET, header)
            }
            this.updateSize(header.len(), index1)
            // Insert the new header
            this.insert(header, hash)
            // Recompute realIdx as it just changed.
            val newRealIdx = index1.wrappingAdd(this.inserted)
            // The previous node in the linked list may have gotten evicted
            // while making room for this header.
            if (newRealIdx < this.slots.len()) {
                val idx = 0.wrappingSub(this.inserted)
                this.slots[newRealIdx].next = idx
            }
            check(this.assertValidState("bottom"))
            // Even if the previous header was evicted, we can still reference
            // it when inserting the new one...
            return if (statik != null) {
                val n = statik
                // If name is in static table, use it instead
                Index.InsertedValue(n, 0)
            } else {
                Index.InsertedValue(realIdx + DYN_OFFSET, 0)
            }
        }
    }

    public open fun indexVacant(header: Header<HeaderName>, hash: HashValue, dist: Int, probe: Int, statik: Pair<Int, Boolean>?): Index {
        var dist1 = dist
        var probe1 = probe
        if (header.isSensitive()) {
            return Index.new(statik, header)
        }
        check(this.assertValidState("top"))
        check(dist1 == 0 || this.indices.get(probe1.wrappingSub(1) and this.mask) != null)
        // Passing in `Int.MAX` for prevIdx since there is no previous
        // header in this case.
        if (this.updateSize(header.len(), null)) {
            while (dist1 != 0) {
                val back = probe1.wrappingSub(1) and this.mask
                when (val matchVal = this.indices.get(back)) {
                    null -> {
                        probe1 = back
                        dist1 -= 1
                    }
                    else -> {
                        val pos = matchVal
                        val theirDist = probeDistance(this.mask, pos.hash, back)
                        if (theirDist < (dist1 - 1)) {
                            probe1 = back
                            dist1 -= 1
                        } else {
                            break
                        }
                    }
                }
            }
        }
        check(this.assertValidState("after update"))
        this.insert(header, hash)
        val posIdx = 0.wrappingSub(this.inserted)
        val prev = this.indices.get(probe1).replace(Pos(index = posIdx, hash = hash))
        if (prev != null) {
            var prev1 = prev
            // Shift forward
            var probe2 = probe1 + 1
            check(this.indices.len() > 0)
            while (true) {
                if (probe2 < this.indices.len()) {
                    run {
                        val pos1 = this.indices.get(probe2)
                        prev1 = when (val matchVal1 = pos1.replace(prev1)) {
                            null -> {
                                break
                            }
                            else -> {
                                val p = matchVal1
                                p
                            }
                        }
                    }
                    probe2 += 1
                } else {
                    probe2 = 0
                }
            }
        }
        check(this.assertValidState("bottom"))
        return if (statik != null) {
            val n = statik.first
            Index.InsertedValue(n, 0)
        } else {
            Index.Inserted(0)
        }
    }

    public open fun insert(header: Header<HeaderName>, hash: HashValue) {
        this.inserted = this.inserted.wrappingAdd(1)
        this.slots.pushFront(Slot(hash = hash, header = header, next = null))
    }

    public open fun resize(size: Int) {
        this.maxSize = size
        if (size == 0) {
            this.size = 0
            this.indices.fill(null)
            this.slots.clear()
            this.inserted = 0
        } else {
            this.converge(null)
        }
    }

    public open fun updateSize(len: Int, prevIdx: Int?): Boolean {
        this.size += len
        return this.converge(prevIdx)
    }

    public open fun converge(prevIdx: Int?): Boolean {
        var ret = false
        while (this.size > this.maxSize) {
            ret = true
            this.evict(prevIdx)
        }
        return ret
    }

    public open fun evict(prevIdx: Int?) {
        val posIdx = (this.slots.len() - 1).wrappingSub(this.inserted)
        check(!this.slots.isEmpty())
        check(this.assertValidState("one"))
        // Remove the header
        val slot = this.slots.popBack()!!
        var probe = desiredPos(this.mask, slot.hash)
        // Update the size
        this.size -= slot.header.len()
        check(this
            .indices.mapNotNull({ p -> p!! })
            .filter({ p -> p.index == posIdx })
            .count() == 1)
        check(this.indices.len() > 0)
        while (true) {
            if (probe < this.indices.len()) {
                run {
                    check(this.indices.get(probe) != null)
                    val pos = this.indices.get(probe)!!
                    if (pos.index == posIdx) {
                        when (val matchVal = slot.next) {
                            null -> {
                                if (pos.index == prevIdx) {
                                    pos.index = 0.wrappingSub(this.inserted + 1)
                                    this.indices.set(probe, pos)
                                } else {
                                    this.indices.set(probe, null)
                                    this.removePhaseTwo(probe)
                                }
                            }
                            else -> {
                                val idx = matchVal
                                pos.index = idx
                                this.indices.set(probe, pos)
                            }
                        }
                        break
                    }
                }
                probe += 1
            } else {
                probe = 0
            }
        }
        check(this.assertValidState("two"))
    }

    // Shifts all indices that were displaced by the header that has just been
    // removed.
    public open fun removePhaseTwo(probe: Int) {
        val probe1 = probe
        var lastProbe = probe1
        var probe2 = probe1 + 1
        check(this.indices.len() > 0)
        while (true) {
            if (probe2 < this.indices.len()) {
                run {
                    when (val matchVal = this.indices.get(probe2)) {
                        null -> {
                            break
                        }
                        else -> {
                            val pos = matchVal
                            if (probeDistance(this.mask, pos.hash, probe2) > 0) {
                                this.indices.set(lastProbe, this.indices.get(probe2).take())
                            } else {
                                break
                            }
                        }
                    }
                    lastProbe = probe2
                }
                probe2 += 1
            } else {
                probe2 = 0
            }
        }
        check(this.assertValidState("two"))
    }

    public open fun reserveOne() {
        val len = this.slots.len()
        if (len == this.capacity()) {
            if (len == 0) {
                val newRawCap = 8
                this.mask = 8 - 1
                this.indices = Vec.fromElem<Pos?>(null, (newRawCap).toInt(), Pos.TYPE_LAYOUT)
            } else {
                val rawCap = this.indices.len()
                this.grow(rawCap shl 1)
            }
        }
    }

    public open fun grow(newRawCap: Int) {
        // This path can never be reached when handling the first allocation in
        // the map.
        check(this.assertValidState("top"))
        // find first ideally placed element -- start of cluster
        var firstIdeal = 0
        for ((i, pos) in this.indices.mapIndexed { index, item -> Pair(index, item) }) {
            when (val matchVal = pos!!) {
                null -> {}
                else -> {
                    val pos1 = matchVal
                    if (0 == probeDistance(this.mask, pos1.hash, i)) {
                        firstIdeal = i
                        break
                    }
                }
            }
        }
        // visit the entries in an order where we can simply reinsert them
        // into self.indices without any bucket stealing.
        val oldIndices = (this.indices).also { this.indices = Vec.fromElem<Pos?>(null, newRawCap, Pos.TYPE_LAYOUT) }
        this.mask = newRawCap.wrappingSub(1)
        for (pos2 in oldIndices[firstIdeal until oldIndices.size]) {
            this.reinsertEntryInOrder(pos2)
        }
        for (pos3 in oldIndices[0 until firstIdeal]) {
            this.reinsertEntryInOrder(pos3)
        }
        check(this.assertValidState("bottom"))
    }

    public open fun reinsertEntryInOrder(pos: Pos?) {
        if (pos != null) {
            val pos1 = pos
            // Find first empty bucket and insert there
            var probe = desiredPos(this.mask, pos1.hash)
            check(this.indices.len() > 0)
            while (true) {
                if (probe < this.indices.len()) {
                    run {
                        if (this.indices.get(probe) == null) {
                            // empty bucket, insert here
                            this.indices.set(probe, pos1)
                            return
                        }
                        check(run {
                            val them = this.indices.get(probe)!!
                            val theirDistance = probeDistance(this.mask, them.hash, probe)
                            val ourDistance = probeDistance(this.mask, pos1.hash, probe)
                            theirDistance >= ourDistance
                        })
                    }
                    probe += 1
                } else {
                    probe = 0
                }
            }
        }
    }

    public open fun assertValidState(arg0: String): Boolean = true

    public companion object {
        public operator fun invoke(
            mask: Int,
            indices: Vec<Pos?, Global>,
            slots: VecDeque<Slot, io.github.kotlinmania.rustlang.alloc.alloc.Global>,
            inserted: Int,
            size: Int,
            maxSize: Int,
        ): Table = Table(
            mask = mask,
            indicesCtorArg = indices,
            slotsCtorArg = slots,
            inserted = inserted,
            size = size,
            maxSize = maxSize,
        )

        public fun new(maxSize: Int, capacity: Int): Table =
            if (capacity == 0) {
                Table(mask = 0, indices = Vec.new<Pos?>(Pos.TYPE_LAYOUT), slots = VecDeque.new<Slot>(NativeHandleTypeLayout<Slot>()), inserted = 0, size = 0, maxSize = maxSize)
            } else {
                val capacity1 = maxOf(toRawCapacity(capacity).nextPowerOfTwo(), 8)
                Table(mask = capacity1.wrappingSub(1), indices = Vec.fromElem<Pos?>(null, (capacity1).toInt(), Pos.TYPE_LAYOUT), slots = VecDeque.withCapacity<Slot>(usableCapacity(capacity1), NativeHandleTypeLayout<Slot>()), inserted = 0, size = 0, maxSize = maxSize)
            }
    }
}

public sealed class Index {
    // The header is already fully indexed
    public class Indexed internal constructor(public var field0: Int, field1CtorArg: Header<HeaderName>) : Index() {
        public var field1: Header<HeaderName> = field1CtorArg
            internal set

        public operator fun component1(): Int = this.field0

        public operator fun component2(): Header<HeaderName> = this.field1

        public fun copy(field0: Int = this.field0, field1: Header<HeaderName> = this.field1): Indexed = Indexed(field0 = field0, field1CtorArg = field1)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Indexed) return false
            if (this.field0 != other.field0) return false
            if (this.field1 != other.field1) return false
            return true
        }

        override fun hashCode(): Int {
            var result = this.field0.hashCode()
            result = 31 * result + this.field1.hashCode()
            return result
        }

        public companion object {
            public operator fun invoke(
                field0: Int,
                field1: Header<HeaderName>,
            ): Indexed = Indexed(
                field0 = field0,
                field1CtorArg = field1,
            )
        }
    }

    // The name is indexed, but not the value
    public class Name internal constructor(public var field0: Int, field1CtorArg: Header<HeaderName>) : Index() {
        public var field1: Header<HeaderName> = field1CtorArg
            internal set

        public operator fun component1(): Int = this.field0

        public operator fun component2(): Header<HeaderName> = this.field1

        public fun copy(field0: Int = this.field0, field1: Header<HeaderName> = this.field1): Name = Name(field0 = field0, field1CtorArg = field1)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Name) return false
            if (this.field0 != other.field0) return false
            if (this.field1 != other.field1) return false
            return true
        }

        override fun hashCode(): Int {
            var result = this.field0.hashCode()
            result = 31 * result + this.field1.hashCode()
            return result
        }

        public companion object {
            public operator fun invoke(
                field0: Int,
                field1: Header<HeaderName>,
            ): Name = Name(
                field0 = field0,
                field1CtorArg = field1,
            )
        }
    }

    // The full header has been inserted into the table.
    public data class Inserted(
        public var value: Int,
    ) : Index()

    // Only the value has been inserted (hpack table idx, slots idx)
    public data class InsertedValue(
        public var field0: Int,
        public var field1: Int,
    ) : Index()

    // The header is not indexed by this table
    public class NotIndexed internal constructor(valueCtorArg: Header<HeaderName>) : Index() {
        public var value: Header<HeaderName> = valueCtorArg
            internal set

        public operator fun component1(): Header<HeaderName> = this.value

        public fun copy(value: Header<HeaderName> = this.value): NotIndexed = NotIndexed(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is NotIndexed) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun invoke(
                value: Header<HeaderName>,
            ): NotIndexed = NotIndexed(
                valueCtorArg = value,
            )
        }
    }

    public companion object {
        /**
         * Index for a full match in the dynamic table.
         *
         * A sensitive header must not become an index reference: whether its
         * value is already in the table depends on earlier, possibly
         * attacker-influenced, headers, so a short index versus a literal would
         * leak equality through the encoded length (RFC 7541 section 7.1).
         * Reuse the name index and emit a never-indexed literal instead,
         * leaving the table untouched. Static table entries hold no secrets,
         * so static full matches stay indexed.
         */
        public fun dynamicMatch(n: Int, header: Header<HeaderName>): Index =
            if (header.isSensitive()) {
                Index.Name(n, header)
            } else {
                Index.Indexed(n, header)
            }

        public fun new(v: Pair<Int, Boolean>?, e: Header<HeaderName>): Index =
            when {
                v == null -> Index.NotIndexed(e)
                v != null && v.second == true -> {
                    val n = v.first
                    Index.Indexed(n, e)
                }
                else -> {
                    val n1 = v.first
                    Index.Name(n1, e)
                }
            }
    }
}

public open class Slot internal constructor(
    public var hash: HashValue,
    headerCtorArg: Header<HeaderName>,
    public var next: Int?,
) {
    public var header: Header<HeaderName> = headerCtorArg
        internal set

    override fun toString(): String = "Slot(hash=$hash, header=$header, next=$next)"

    public companion object {
        public operator fun invoke(
            hash: HashValue,
            header: Header<HeaderName>,
            next: Int?,
        ): Slot = Slot(
            hash = hash,
            headerCtorArg = header,
            next = next,
        )
    }
}

public open class Pos(
    public var index: Int,
    public var hash: HashValue,
) {
    public open fun clone(): Pos = Pos(index, hash)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Pos) return false
        if (this.index != other.index) return false
        if (this.hash != other.hash) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.index.hashCode()
        result = 31 * result + this.hash.hashCode()
        return result
    }

    override fun toString(): String = "Pos(index=$index, hash=$hash)"

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<Pos> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "Pos",
                    fields = listOf(
                        FieldSpec("index", 4L, 4L),
                        FieldSpec("hash", 4L, 4L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    Pos(
                        (PrimitiveLayouts.USIZE32).readNative(addr),
                        (HashValue.typeLayout()).readNative(addr + 4L),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.USIZE32).writeNative(addr, value.index)
                    (HashValue.typeLayout()).writeNative(addr + 4L, value.hash)
                },
            )

        public fun typeLayout(): StructTypeLayout<Pos> = TYPE_LAYOUT
    }
}

public open class HashValue(
    public var value: Int,
) {
    public var field0: Int
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): HashValue = HashValue(value)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is HashValue) return false
        if (this.value != other.value) return false
        return true
    }

    override fun hashCode(): Int = this.value.hashCode()

    override fun toString(): String = "HashValue(value=$value)"

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<HashValue> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "HashValue",
                    fields = listOf(
                        FieldSpec("value", 4L, 4L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    HashValue(
                        (PrimitiveLayouts.USIZE32).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.USIZE32).writeNative(addr, value.value)
                },
            )

        public fun typeLayout(): StructTypeLayout<HashValue> = TYPE_LAYOUT
    }
}

public val MAX_SIZE: Int = 1 shl 16

public val DYN_OFFSET: Int = 62

internal fun usableCapacity(cap: Int): Int = cap - cap / 4

internal fun toRawCapacity(n: Int): Int = n + n / 3

internal fun desiredPos(mask: Int, hash: HashValue): Int = hash.value and mask

internal fun probeDistance(mask: Int, hash: HashValue, current: Int): Int = current.wrappingSub(desiredPos(mask, hash)) and mask

internal fun hashHeader(header: Header<HeaderName>): HashValue {
    val MASK: ULong = (MAX_SIZE.toULong()) - 1uL
    val h = FnvHasher.default()
    header.name().hash(h)
    return HashValue((h.finish() and MASK).toInt())
}

/**
 * Checks the static table for the header. If found, returns the index and a
 * boolean representing if the value matched as well.
 */
internal fun indexStatic(header: Header<HeaderName>): Pair<Int, Boolean>? =
    when (header) {
        is Header.Field -> {
            val name = header.name
            val value = header.value
            when (name) {
                ACCEPT_CHARSET -> Pair(15, false)
                ACCEPT_ENCODING -> {
                    if (value == "gzip, deflate") {
                        Pair(16, true)
                    } else {
                        Pair(16, false)
                    }
                }
                ACCEPT_LANGUAGE -> Pair(17, false)
                ACCEPT_RANGES -> Pair(18, false)
                ACCEPT -> Pair(19, false)
                ACCESS_CONTROL_ALLOW_ORIGIN -> Pair(20, false)
                AGE -> Pair(21, false)
                ALLOW -> Pair(22, false)
                AUTHORIZATION -> Pair(23, false)
                CACHE_CONTROL -> Pair(24, false)
                CONTENT_DISPOSITION -> Pair(25, false)
                CONTENT_ENCODING -> Pair(26, false)
                CONTENT_LANGUAGE -> Pair(27, false)
                io.github.kotlinmania.http.header.ContentLength -> Pair(28, false)
                CONTENT_LOCATION -> Pair(29, false)
                CONTENT_RANGE -> Pair(30, false)
                CONTENT_TYPE -> Pair(31, false)
                COOKIE -> Pair(32, false)
                DATE -> Pair(33, false)
                ETAG -> Pair(34, false)
                EXPECT -> Pair(35, false)
                EXPIRES -> Pair(36, false)
                FROM -> Pair(37, false)
                HOST -> Pair(38, false)
                IF_MATCH -> Pair(39, false)
                IF_MODIFIED_SINCE -> Pair(40, false)
                IF_NONE_MATCH -> Pair(41, false)
                IF_RANGE -> Pair(42, false)
                IF_UNMODIFIED_SINCE -> Pair(43, false)
                LAST_MODIFIED -> Pair(44, false)
                LINK -> Pair(45, false)
                LOCATION -> Pair(46, false)
                MAX_FORWARDS -> Pair(47, false)
                PROXY_AUTHENTICATE -> Pair(48, false)
                PROXY_AUTHORIZATION -> Pair(49, false)
                RANGE -> Pair(50, false)
                REFERER -> Pair(51, false)
                REFRESH -> Pair(52, false)
                RETRY_AFTER -> Pair(53, false)
                SERVER -> Pair(54, false)
                SET_COOKIE -> Pair(55, false)
                STRICT_TRANSPORT_SECURITY -> Pair(56, false)
                TRANSFER_ENCODING -> Pair(57, false)
                USER_AGENT -> Pair(58, false)
                VARY -> Pair(59, false)
                VIA -> Pair(60, false)
                WWW_AUTHENTICATE -> Pair(61, false)
                else -> null
            }
        }
        is Header.Authority -> Pair(1, false)
        is Header.Method -> {
            val (v) = header
            when (v) {
                Method.GET -> Pair(2, true)
                Method.POST -> Pair(3, true)
                else -> Pair(2, false)
            }
        }
        is Header.Scheme -> {
            val (v1) = header
            when (v1.deref()) {
                "http" -> Pair(6, true)
                "https" -> Pair(7, true)
                else -> Pair(6, false)
            }
        }
        is Header.Path -> {
            val (v2) = header
            when (v2.deref()) {
                "/" -> Pair(4, true)
                "/index.html" -> Pair(5, true)
                else -> Pair(4, false)
            }
        }
        is Header.Protocol -> null
        is Header.Status -> {
            val (v3) = header
            when (UShort.from(v3)) {
                200u.toUShort() -> Pair(8, true)
                204u.toUShort() -> Pair(9, true)
                206u.toUShort() -> Pair(10, true)
                304u.toUShort() -> Pair(11, true)
                400u.toUShort() -> Pair(12, true)
                404u.toUShort() -> Pair(13, true)
                500u.toUShort() -> Pair(14, true)
                else -> Pair(8, false)
            }
        }
    }
