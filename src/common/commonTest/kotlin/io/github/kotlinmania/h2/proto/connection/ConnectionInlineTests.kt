// port-lint: tests proto/connection.rs
package io.github.kotlinmania.h2.proto.connection

import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.settings.DEFAULT_INITIAL_WINDOW_SIZE
import io.github.kotlinmania.h2.proto.DEFAULT_DATA_FRAME_BUDGET
import io.github.kotlinmania.h2.proto.MAX_WINDOW_SIZE

public class ConnectionInlineTests {
    @kotlin.test.Test
    public fun autoDataFrameBudgetScalesWithConnectionWindow() {
        check(DataFrameBudget.Auto.resolve(null) == DEFAULT_INITIAL_WINDOW_SIZE.toInt() / 2)
        check(DataFrameBudget.Auto.resolve(DEFAULT_INITIAL_WINDOW_SIZE) == DEFAULT_INITIAL_WINDOW_SIZE.toInt() / 2)
        check(DataFrameBudget.Auto.resolve(1024u * 1024u) == 512 * 1024)
    }

    @kotlin.test.Test
    public fun autoDataFrameBudgetHasMinimum() {
        check(DataFrameBudget.Auto.resolve(1u) == DEFAULT_DATA_FRAME_BUDGET)
        check(DataFrameBudget.Auto.resolve(MAX_WINDOW_SIZE) == MAX_WINDOW_SIZE.toInt() / 2)
    }

    @kotlin.test.Test
    public fun configuredDataFrameBudgetIsUnchanged() {
        check(DataFrameBudget.Configured(123).resolve(MAX_WINDOW_SIZE) == 123)
    }
}
