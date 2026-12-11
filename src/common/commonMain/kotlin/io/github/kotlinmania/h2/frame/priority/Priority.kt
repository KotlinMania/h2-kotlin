// port-lint: source frame/priority.rs
package io.github.kotlinmania.h2.frame.priority

import io.github.kotlinmania.h2.frame.Error
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.head.Head
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.rustlang.core.result.Result

public open class Priority(
    public var streamId: StreamId,
    public var dependency: StreamDependency,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is Priority) return false
        if (this.streamId != other.streamId) return false
        if (this.dependency != other.dependency) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.streamId.hashCode()
        result = 31 * result + this.dependency.hashCode()
        return result
    }

    override fun toString(): String = "Priority(streamId=$streamId, dependency=$dependency)"

    public companion object {
        public fun load(head: Head, payload: List<UByte>): Result<Priority, Error> {
            val dependency = when (val tryResult = StreamDependency.load(payload)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Priority, Error>(tryResult.errValue()) }
            if (dependency.dependencyId() == head.streamId()) {
                return Result.Err<Priority, Error>(Error.InvalidDependencyId)
            }
            return Result.Ok<Priority, Error>(Priority(streamId = head.streamId(), dependency = dependency))
        }
    }
}

public open class StreamDependency(
    /**
     * The ID of the stream dependency target
     */
    internal var dependencyId: StreamId,
    /**
     * The weight for the stream. The value exposed (and set) here is always in
     * the range [0, 255], instead of [1, 256] (as defined in section 5.3.2.)
     * so that the value fits into a `UByte`.
     */
    public var weight: UByte,
    /**
     * True if the stream dependency is exclusive.
     */
    public var isExclusive: Boolean,
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is StreamDependency) return false
        if (this.dependencyId != other.dependencyId) return false
        if (this.weight != other.weight) return false
        if (this.isExclusive != other.isExclusive) return false
        return true
    }

    override fun hashCode(): Int {
        var result = this.dependencyId.hashCode()
        result = 31 * result + this.weight.hashCode()
        result = 31 * result + this.isExclusive.hashCode()
        return result
    }

    override fun toString(): String = "StreamDependency(dependencyId=$dependencyId, weight=$weight, isExclusive=$isExclusive)"

    // ===== impl StreamDependency =====
    public open fun dependencyId(): StreamId = this.dependencyId

    public companion object {
        public fun new(dependencyId: StreamId, weight: UByte, isExclusive: Boolean): StreamDependency = StreamDependency(dependencyId = dependencyId, weight = weight, isExclusive = isExclusive)

        public fun load(src: List<UByte>): Result<StreamDependency, Error> {
            if (src.size != 5) {
                return Result.Err<StreamDependency, Error>(Error.InvalidPayloadLength)
            }
            // Parse the stream ID and exclusive flag
            val (dependencyId, isExclusive) = StreamId.parse(((src).subList(0, 4)))
            // Read the weight
            val weight = src[4]
            return Result.Ok<StreamDependency, Error>(StreamDependency.new(dependencyId, weight, isExclusive))
        }
    }
}

public fun <B> fromFrameB(src: Priority): Frame<B> = Frame.Priority(src)
