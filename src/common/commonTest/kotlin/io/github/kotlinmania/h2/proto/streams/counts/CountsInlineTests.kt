// port-lint: tests proto/streams/counts.rs
package io.github.kotlinmania.h2.proto.streams.counts

import io.github.kotlinmania.h2.frame.settings.DEFAULT_INITIAL_WINDOW_SIZE
import io.github.kotlinmania.h2.proto.DEFAULT_DATA_FRAME_BUDGET
import io.github.kotlinmania.h2.proto.DEFAULT_DATA_FRAME_OVERHEAD_THRESHOLD
import io.github.kotlinmania.h2.proto.MAX_RECV_EMPTY_DATA_FRAMES
import io.github.kotlinmania.h2.proto.connection.DataFrameBudget
import io.github.kotlinmania.h2.proto.peer.Dyn
import io.github.kotlinmania.h2.proto.streams.Config

internal fun countsConfig(): Config = Config(initialMaxSendStreams = 0, localMaxBufferSize = 0, localNextStreamId = 2.into(), localPushEnabled = false, extendedConnectProtocolEnabled = false, localResetDuration = Duration.ZERO, localResetMax = 0, remoteResetMax = 0, remoteInitWindowSz = DEFAULT_INITIAL_WINDOW_SIZE, remoteMaxInitiated = null, localMaxErrorResetStreams = null, dataFrameBudget = DataFrameBudget.Configured(DEFAULT_DATA_FRAME_BUDGET))

internal fun counts(): Counts = Counts.new(peer.Dyn.Server, countsConfig())

public class CountsInlineTests {
    @kotlin.test.Test
    public fun budgetIsBounded() {
        val budget = Budget.new(10)
        budget.consume(4).unwrap()
        budget.replenish(20)
        check(budget.available() == 10)
    }

    @kotlin.test.Test
    public fun budgetReportsExhaustionWithoutUnderflowing() {
        val budget = Budget.new(10)
        budget.consume(10).unwrap()
        check(budget.consume(1).isErr())
        check(budget.available() == 0)
    }

    @kotlin.test.Test
    public fun resizingBudgetPreservesOutstandingCharges() {
        val budget = Budget.new(100)
        budget.consume(60).unwrap()
        budget.setMax(200)
        check(budget.available() == 140)
        budget.setMax(40)
        check(budget.available() == 0)
        check(budget.consume(1).isErr())
        budget.replenish(30)
        check(budget.available() == 10)
    }

    @kotlin.test.Test
    public fun autoBudgetTracksTargetWindowAndConfiguredBudgetDoesNot() {
        val auto = Counts.new(peer.Dyn.Server, countsConfig().let { structBase1 -> Config(initialMaxSendStreams = structBase1.initialMaxSendStreams, localMaxBufferSize = structBase1.localMaxBufferSize, localNextStreamId = structBase1.localNextStreamId, localPushEnabled = structBase1.localPushEnabled, extendedConnectProtocolEnabled = structBase1.extendedConnectProtocolEnabled, localResetDuration = structBase1.localResetDuration, localResetMax = structBase1.localResetMax, remoteResetMax = structBase1.remoteResetMax, remoteInitWindowSz = structBase1.remoteInitWindowSz, remoteMaxInitiated = structBase1.remoteMaxInitiated, localMaxErrorResetStreams = structBase1.localMaxErrorResetStreams, dataFrameBudget = DataFrameBudget.Auto) })
        auto.setTargetConnectionWindowSize(1024u * 1024u)
        check(auto.dataFrameBudget.max == 512 * 1024)
        for (unused in 0 until 1000) {
            auto.recordDataFrame(171).unwrap()
        }
        val configured = Counts.new(peer.Dyn.Server, countsConfig().let { structBase3 -> Config(initialMaxSendStreams = structBase3.initialMaxSendStreams, localMaxBufferSize = structBase3.localMaxBufferSize, localNextStreamId = structBase3.localNextStreamId, localPushEnabled = structBase3.localPushEnabled, extendedConnectProtocolEnabled = structBase3.extendedConnectProtocolEnabled, localResetDuration = structBase3.localResetDuration, localResetMax = structBase3.localResetMax, remoteResetMax = structBase3.remoteResetMax, remoteInitWindowSz = structBase3.remoteInitWindowSz, remoteMaxInitiated = structBase3.remoteMaxInitiated, localMaxErrorResetStreams = structBase3.localMaxErrorResetStreams, dataFrameBudget = DataFrameBudget.Configured(123)) })
        configured.setTargetConnectionWindowSize(1024u * 1024u)
        check(configured.dataFrameBudget.max == 123)
    }

    @kotlin.test.Test
    public fun goodSizedDataFramesDoNotExhaustBudget() {
        val counts = counts()
        for (unused in 0 until 1000000) {
            counts.recordDataFrame(DEFAULT_DATA_FRAME_OVERHEAD_THRESHOLD).unwrap()
        }
    }

    @kotlin.test.Test
    public fun consumedSmallDataFramesDoNotExhaustBudget() {
        val counts = counts()
        for (unused in 0 until 1000000) {
            counts.recordDataFrame(1).unwrap()
            counts.releaseDataFrame(1)
        }
    }

    @kotlin.test.Test
    public fun emptyDataFramesDoNotConsumeDataFrameBudget() {
        val counts = counts()
        counts.dataFrameBudget = Budget.new(0)
        for (unused in 0 until MAX_RECV_EMPTY_DATA_FRAMES) {
            counts.recordDataFrame(0).unwrap()
        }
        // Empty frames have their own limit, while a non-empty small frame
        // still consumes the independently configured DATA frame budget.
        check(counts.recordDataFrame(0).isErr())
        check(counts.recordDataFrame(1).isErr())
    }

    @kotlin.test.Test
    public fun largeDataFramesDoNotReplenishEmptyDataFrameLimit() {
        val counts = counts()
        for (unused in 0 until MAX_RECV_EMPTY_DATA_FRAMES) {
            counts.recordDataFrame(0).unwrap()
            counts.recordDataFrame(DEFAULT_DATA_FRAME_OVERHEAD_THRESHOLD * 2).unwrap()
        }
        check(counts.recordDataFrame(0).isErr())
    }
}
